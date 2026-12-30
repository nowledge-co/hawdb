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
    aggregate_filter_matches, bind_bound, order_by_uses_expression_alias, project_bound_row,
    project_typed_locator, relational_locator_layout, relational_physical_join_plan_locator_layout,
    resolve_column, resolve_relational_order_target, stream_distinct_batches, stream_top_n_batches,
    visit_relational_rows, AccountedBindingBatch, BatchControl, BindingBatch, BindingBatchSource,
    BlockingExecutionContext, BlockingOperatorMemoryReport, BoundRow, Catalog, ExecutionLimit,
    ExecutionObserver, ExecutorBinding, ExternalTopN, HawDBError, NonZeroUsize, PlannedJoin,
    QueryMemoryLedger, QueryRows, QuerySchema, RefCell, RelationalBaseAccess,
    RelationalIndexRuntime, RelationalKey, RelationalOrderTarget, RelationalPhysicalJoinExecution,
    RelationalPipelineState, RelationalQueryLimits, RelationalRowLocator, RelationalRowRuntime,
    RelationalRowSetLocator, RelationalSortKey, RelationalSortRecord, RelationalState,
    RelationalTableSchema, RelationalValue, Result, Row, SelectProjection, SelectStatement,
    SortDirection, SortItem, SortKey, SqlColumnRef, SqlNullOrder, SqlOrderDirection, SqlPredicate,
    Value,
};
pub(super) use crate::query_output::push_relational_output;
use hawdb_sql::{Expr, ExprKind};

pub(super) struct StreamingProjectionOutput {
    pub(super) rows: QueryRows,
    pub(super) blocking_operator_memory_reports: Vec<BlockingOperatorMemoryReport>,
}

pub(super) const RELATIONAL_SORT_COLUMN_PREFIX: &str = "__hawdb_relational_sort_";

#[derive(Default)]
pub(super) struct RelationalBlockingObserver {
    pub(super) reports: RefCell<Vec<BlockingOperatorMemoryReport>>,
}

impl ExecutionObserver for RelationalBlockingObserver {
    fn record_blocking_memory_report(&self, report: BlockingOperatorMemoryReport) {
        self.reports.borrow_mut().push(report);
    }
}

pub(super) struct ProjectedBatchSource<
    'a,
    'pipeline,
    'filter_ref,
    'filter_inner,
    R: crate::index_runtime::RelationalIndexStoreReader,
> {
    pub(super) select: &'a SelectStatement,
    pub(super) parameters: &'a [Value],
    pub(super) state: &'a RelationalState,
    pub(super) base_schema: &'a RelationalTableSchema,
    pub(super) base_qualifier: &'a str,
    pub(super) base_access: &'a RelationalBaseAccess,
    pub(super) joins: &'a [PlannedJoin<'a>],
    pub(super) tree_execution: Option<&'pipeline RelationalPhysicalJoinExecution<'a>>,
    pub(super) binding_metas: &'a super::BindingMetaTable<'a>,
    pub(super) pipeline: &'pipeline mut RelationalPipelineState<'a>,
    pub(super) index_runtime: &'pipeline RelationalIndexRuntime<'a, R>,
    pub(super) row_runtime: &'pipeline RelationalRowRuntime<'a>,
    pub(super) batch_rows: usize,
    pub(super) batch_memory: NonZeroUsize,
    pub(super) memory_ledger: &'pipeline QueryMemoryLedger,
    pub(super) add_order_keys: bool,
    pub(super) subquery_filter: Option<&'filter_ref super::RelationalSubqueryFilter<'filter_inner>>,
}

pub(super) struct DistinctAggregateValueBatchSource<
    'a,
    'pipeline,
    'filter_ref,
    'filter_inner,
    R: crate::index_runtime::RelationalIndexStoreReader,
> {
    pub(super) select: &'a SelectStatement,
    pub(super) column: &'a SqlColumnRef,
    pub(super) filter: Option<&'a SqlPredicate>,
    pub(super) parameters: &'a [Value],
    pub(super) state: &'a RelationalState,
    pub(super) base_schema: &'a RelationalTableSchema,
    pub(super) base_qualifier: &'a str,
    pub(super) base_access: &'a RelationalBaseAccess,
    pub(super) joins: &'a [PlannedJoin<'a>],
    pub(super) tree_execution: Option<&'pipeline RelationalPhysicalJoinExecution<'a>>,
    pub(super) binding_metas: &'a super::BindingMetaTable<'a>,
    pub(super) pipeline: &'pipeline mut RelationalPipelineState<'a>,
    pub(super) index_runtime: &'pipeline RelationalIndexRuntime<'a, R>,
    pub(super) row_runtime: &'pipeline RelationalRowRuntime<'a>,
    pub(super) batch_rows: usize,
    pub(super) batch_memory: NonZeroUsize,
    pub(super) memory_ledger: &'pipeline QueryMemoryLedger,
    pub(super) subquery_filter: Option<&'filter_ref super::RelationalSubqueryFilter<'filter_inner>>,
}

impl<R: crate::index_runtime::RelationalIndexStoreReader> BindingBatchSource<()>
    for DistinctAggregateValueBatchSource<'_, '_, '_, '_, R>
{
    fn execute(
        &mut self,
        _input: &(),
        _execution_limit: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let mut batch = AccountedBindingBatch::with_ledger(
            "RelationalCountDistinctExec input",
            self.batch_rows,
            self.batch_memory,
            self.memory_ledger,
        );
        let copies = super::projection_memory::copy_account(self.memory_ledger);
        let mut control = BatchControl::Continue;
        visit_relational_rows(
            super::RelationalQueryScanContext {
                select: self.select,
                parameters: self.parameters,
                state: self.state,
                base_schema: self.base_schema,
                base_qualifier: self.base_qualifier,
                base_access: self.base_access,
                joins: self.joins,
                tree_execution: self.tree_execution,
                binding_metas: self.binding_metas,
                index_runtime: self.index_runtime,
                row_runtime: self.row_runtime,
                subquery_filter: self.subquery_filter,
            },
            self.pipeline,
            &mut |row| {
                if !aggregate_filter_matches(self.filter, &row, self.parameters)? {
                    return Ok(true);
                }
                let value = resolve_column(&row, self.column)?;
                if matches!(value, RelationalValue::Null) {
                    return Ok(true);
                }
                let _copies = super::projection_memory::admit_distinct_value(
                    value,
                    &copies,
                    self.batch_memory.get(),
                )?;
                control = batch.push(
                    ExecutorBinding::scalar("value", relational_sort_value(value)?),
                    emit,
                )?;
                if control == BatchControl::Continue && batch.is_full() {
                    control = batch.emit(emit)?;
                }
                Ok(control == BatchControl::Continue)
            },
        )?;
        if control == BatchControl::Continue && !batch.is_empty() {
            control = batch.emit(emit)?;
        }
        Ok(control)
    }
}

impl<R: crate::index_runtime::RelationalIndexStoreReader> BindingBatchSource<()>
    for ProjectedBatchSource<'_, '_, '_, '_, R>
{
    fn execute(
        &mut self,
        _input: &(),
        _execution_limit: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let mut batch = AccountedBindingBatch::with_ledger(
            "RelationalDistinctProjectionExec input",
            self.batch_rows,
            self.batch_memory,
            self.memory_ledger,
        );
        let account = self.memory_ledger.account_static(
            super::QueryMemoryClass::PipelineBatch,
            "relational projection copies",
            self.memory_ledger.query_budget_bytes(),
        );
        let mut control = BatchControl::Continue;
        visit_relational_rows(
            super::RelationalQueryScanContext {
                select: self.select,
                parameters: self.parameters,
                state: self.state,
                base_schema: self.base_schema,
                base_qualifier: self.base_qualifier,
                base_access: self.base_access,
                joins: self.joins,
                tree_execution: self.tree_execution,
                binding_metas: self.binding_metas,
                index_runtime: self.index_runtime,
                row_runtime: self.row_runtime,
                subquery_filter: self.subquery_filter,
            },
            self.pipeline,
            &mut |row| {
                let _copies = super::projection_memory::admit_ordinary(
                    self.select,
                    &row,
                    self.parameters,
                    &account,
                    self.batch_memory.get(),
                    self.add_order_keys,
                )?;
                let mut projected =
                    project_bound_row(&row, &self.select.projection, self.parameters)?;
                if self.add_order_keys {
                    add_relational_order_keys(self.select, &row, &mut projected)?;
                }
                control = batch.push(ExecutorBinding::values(projected), emit)?;
                if control == BatchControl::Continue && batch.is_full() {
                    control = batch.emit(emit)?;
                }
                Ok(control == BatchControl::Continue)
            },
        )?;
        if control == BatchControl::Continue && !batch.is_empty() {
            control = batch.emit(emit)?;
        }
        Ok(control)
    }
}

pub(super) struct DistinctBatchSource<'a> {
    pub(super) input: &'a mut dyn BindingBatchSource<()>,
    pub(super) input_plan: &'a (),
    pub(super) catalog: &'a Catalog,
    pub(super) memory: &'a hawdb_executor::ExecutionMemoryConfig,
    pub(super) memory_ledger: &'a QueryMemoryLedger,
    pub(super) task_context: Option<&'a hawdb_core::RuntimeTaskContext>,
    pub(super) observer: &'a dyn ExecutionObserver,
}

impl BindingBatchSource<()> for DistinctBatchSource<'_> {
    fn execute(
        &mut self,
        _input: &(),
        execution_limit: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        stream_distinct_batches(
            self.input_plan,
            self.input,
            BlockingExecutionContext {
                catalog: self.catalog,
                memory: self.memory,
                memory_ledger: self.memory_ledger,
                task_context: self.task_context,
                observer: self.observer,
                graph: None,
            },
            execution_limit,
            emit,
        )
    }
}

pub(super) struct ProjectedSortKeyBatchSource<'a> {
    pub(super) input: &'a mut dyn BindingBatchSource<()>,
    pub(super) order_columns: &'a [(String, hawdb_sql::SqlOrderItem)],
    pub(super) memory: &'a hawdb_executor::ExecutionMemoryConfig,
    pub(super) memory_ledger: &'a QueryMemoryLedger,
}

impl BindingBatchSource<()> for ProjectedSortKeyBatchSource<'_> {
    fn execute(
        &mut self,
        input_plan: &(),
        execution_limit: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let account = self.memory_ledger.account_static(
            super::QueryMemoryClass::PipelineBatch,
            "relational DISTINCT ordering copies",
            self.memory.query_memory_bytes,
        );
        let mut output = AccountedBindingBatch::with_ledger(
            "RelationalDistinctOrderingExec",
            self.memory.batch_rows.get(),
            self.memory.batch_payload_bytes,
            self.memory_ledger,
        );
        let control = self
            .input
            .execute(input_plan, execution_limit, &mut |batch| {
                let mut incoming = account.reserve(
                    batch
                        .iter()
                        .map(hawdb_executor::binding::binding_memory_bytes)
                        .fold(0usize, usize::saturating_add),
                )?;
                for mut binding in batch {
                    let original_bytes = hawdb_executor::binding::binding_memory_bytes(&binding);
                    let _copies = super::projection_memory::admit_projected_order_keys(
                        &binding,
                        self.order_columns,
                        &account,
                        self.memory.batch_payload_bytes.get(),
                    )?;
                    for (ordinal, (column, item)) in self.order_columns.iter().enumerate() {
                        let value = binding.values.get(column).cloned().ok_or_else(|| {
                            HawDBError::Semantic(format!(
                                "DISTINCT ORDER BY column {} is not projected",
                                item.expression
                                    .as_column()
                                    .expect("ORDER BY column was validated")
                                    .name
                            ))
                        })?;
                        binding.values.insert(
                            relational_sort_column(ordinal),
                            postgres_sort_key(value, item.direction, item.nulls),
                        );
                    }
                    let control = output.push(binding, emit)?;
                    incoming.shrink(original_bytes);
                    if control == BatchControl::Stop {
                        return Ok(control);
                    }
                }
                Ok(BatchControl::Continue)
            })?;
        if control == BatchControl::Stop {
            return Ok(control);
        }
        output.emit(emit)
    }
}

pub(super) fn execute_blocking_projection<'a>(
    output_schema: &QuerySchema,
    scan: super::RelationalQueryScanContext<
        'a,
        '_,
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    pipeline: &mut RelationalPipelineState<'a>,
    env: super::RelationalExecutionEnv<'_>,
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
        binding_metas,
        index_runtime,
        row_runtime,
        subquery_filter,
    } = scan;
    let super::RelationalExecutionEnv {
        limits,
        execution_memory: memory,
        memory_ledger,
    } = env;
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
    let input_plan = ();
    let catalog = Catalog::default();
    let observer = RelationalBlockingObserver::default();
    let task_context = pipeline.task_context;
    let mut output = Vec::with_capacity(
        detection_limit
            .min(limits.max_output_rows)
            .min(pipeline.batch_rows),
    );
    let mut payload_bytes = 0usize;

    if detection_limit == 0 {
        return Ok(StreamingProjectionOutput {
            rows: QueryRows::try_from_named_rows(output_schema.clone(), output)?,
            blocking_operator_memory_reports: Vec::new(),
        });
    }

    if select.distinct {
        let mut projected = ProjectedBatchSource {
            select,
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
            batch_rows: memory.batch_rows.get(),
            batch_memory: memory.batch_payload_bytes,
            memory_ledger,
            add_order_keys: false,
            subquery_filter,
        };
        let mut distinct = DistinctBatchSource {
            input: &mut projected,
            input_plan: &input_plan,
            catalog: &catalog,
            memory,
            memory_ledger,
            task_context,
            observer: &observer,
        };
        if select.order_by.is_empty() {
            let mut skipped = 0usize;
            stream_distinct_batches(
                &input_plan,
                distinct.input,
                BlockingExecutionContext {
                    catalog: &catalog,
                    memory,
                    memory_ledger,
                    task_context,
                    observer: &observer,
                    graph: None,
                },
                ExecutionLimit {
                    output_rows: Some(offset.saturating_add(detection_limit)),
                },
                &mut |batch| {
                    let batch = batch
                        .into_iter()
                        .filter(|_| {
                            if skipped < offset {
                                skipped += 1;
                                false
                            } else {
                                true
                            }
                        })
                        .collect();
                    consume_projected_batch(
                        batch,
                        &mut output,
                        &mut payload_bytes,
                        detection_limit,
                        limits,
                    )
                },
            )?;
        } else {
            let order_columns = projected_order_columns(select)?;
            let mut keyed = ProjectedSortKeyBatchSource {
                input: &mut distinct,
                order_columns: &order_columns,
                memory,
                memory_ledger,
            };
            execute_relational_order(
                &input_plan,
                &mut keyed,
                select,
                offset,
                detection_limit,
                BlockingExecutionContext {
                    catalog: &catalog,
                    memory,
                    memory_ledger,
                    task_context,
                    observer: &observer,
                    graph: None,
                },
                &mut |batch| {
                    consume_projected_batch(
                        batch,
                        &mut output,
                        &mut payload_bytes,
                        detection_limit,
                        limits,
                    )
                },
            )?;
        }
    } else if order_by_uses_expression_alias(select)? {
        let mut projected = ProjectedBatchSource {
            select,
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
            batch_rows: memory.batch_rows.get(),
            batch_memory: memory.batch_payload_bytes,
            memory_ledger,
            add_order_keys: true,
            subquery_filter,
        };
        execute_relational_order(
            &input_plan,
            &mut projected,
            select,
            offset,
            detection_limit,
            BlockingExecutionContext {
                catalog: &catalog,
                memory,
                memory_ledger,
                task_context,
                observer: &observer,
                graph: None,
            },
            &mut |batch| {
                consume_projected_batch(
                    batch,
                    &mut output,
                    &mut payload_bytes,
                    detection_limit,
                    limits,
                )
            },
        )?;
    } else {
        let copies = memory_ledger.account_static(
            super::QueryMemoryClass::PipelineBatch,
            "relational ordering copies",
            memory.query_memory_bytes,
        );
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
            "TopNExec",
            "relational-topn",
            offset,
            detection_limit,
            memory,
            memory_ledger,
            task_context,
        );
        let mut order_columns = Vec::with_capacity(select.order_by.len());
        let mut order_specs = Vec::with_capacity(select.order_by.len());
        for item in &select.order_by {
            let column = match resolve_relational_order_target(select, item)? {
                RelationalOrderTarget::InputColumn(column)
                | RelationalOrderTarget::ProjectionColumn { column, .. } => column,
                RelationalOrderTarget::ProjectionExpression { .. } => {
                    unreachable!("expression ORDER BY aliases use projected batch sorting")
                }
            };
            order_columns.push(column);
            order_specs.push((item.direction, item.nulls));
        }
        const INLINE_ORDER_KEYS: usize = 8;
        const INLINE_LOCATOR_BINDINGS: usize = 8;
        visit_relational_rows(scan, pipeline, &mut |row| {
            let _copies = super::projection_memory::admit_sort_input(
                select,
                &row,
                &copies,
                memory.blocking_operator_bytes.get(),
            )?;
            let mut inline_values = [&RelationalValue::Null; INLINE_ORDER_KEYS];
            let mut overflow_values = Vec::new();
            let sort_values: &[&RelationalValue] = if order_columns.len() <= INLINE_ORDER_KEYS {
                for (slot, column) in inline_values.iter_mut().zip(&order_columns) {
                    *slot = ensure_order_value_hydrated(resolve_column(&row, column)?)?;
                }
                &inline_values[..order_columns.len()]
            } else {
                overflow_values.reserve(order_columns.len());
                for column in &order_columns {
                    overflow_values
                        .push(ensure_order_value_hydrated(resolve_column(&row, column)?)?);
                }
                overflow_values.as_slice()
            };
            let mut inline_pks = [None; INLINE_LOCATOR_BINDINGS];
            let mut overflow_pks = Vec::new();
            let primary_keys: &[Option<&RelationalKey>] =
                if row.bindings.len() <= INLINE_LOCATOR_BINDINGS {
                    for (table_id, (slot, binding)) in
                        inline_pks.iter_mut().zip(&row.bindings).enumerate()
                    {
                        if let Some(primary_key) = binding.primary_key() {
                            u32::try_from(table_id).map_err(|_| {
                                HawDBError::Execution(
                                    "typed relational locator table count exceeds u32".to_string(),
                                )
                            })?;
                            *slot = Some(primary_key);
                        }
                    }
                    &inline_pks[..row.bindings.len()]
                } else {
                    overflow_pks.reserve(row.bindings.len());
                    for (table_id, binding) in row.bindings.iter().enumerate() {
                        let primary_key = binding.primary_key();
                        if primary_key.is_some() {
                            u32::try_from(table_id).map_err(|_| {
                                HawDBError::Execution(
                                    "typed relational locator table count exceeds u32".to_string(),
                                )
                            })?;
                        }
                        overflow_pks.push(primary_key);
                    }
                    overflow_pks.as_slice()
                };
            let estimated_bytes =
                RelationalSortRecord::estimated_memory_bytes_borrowed(sort_values, primary_keys);
            order.push_lazy(
                estimated_bytes,
                |worst| {
                    RelationalSortRecord::compare_borrowed(sort_values, &order_specs, worst)
                        == std::cmp::Ordering::Less
                },
                || {
                    let mut sort_keys = Vec::with_capacity(sort_values.len());
                    for (&value, &(direction, nulls)) in sort_values.iter().zip(&order_specs) {
                        sort_keys.push(RelationalSortKey::new(value.clone(), direction, nulls)?);
                    }
                    let mut locators = Vec::with_capacity(primary_keys.len());
                    for (table_id, primary_key) in primary_keys.iter().enumerate() {
                        let locator = primary_key.map(|primary_key| {
                            let table_id =
                                u32::try_from(table_id).expect("validated locator table id");
                            RelationalRowLocator::new(table_id, primary_key.clone())
                        });
                        locators.push(locator);
                    }
                    Ok(RelationalSortRecord::new(
                        sort_keys,
                        RelationalRowSetLocator::new(locators),
                    ))
                },
            )?;
            Ok(true)
        })?;
        let report = order.finish(|record| {
            let row = project_typed_locator(
                &record.into_locator(),
                &locator_layout,
                select,
                parameters,
                row_runtime,
                &copies,
                usize::MAX,
            )?;
            push_relational_output(row, &mut output, &mut payload_bytes, limits)?;
            Ok(output.len() < detection_limit)
        })?;
        observer.record_blocking_memory_report(report);
    }
    Ok(StreamingProjectionOutput {
        rows: QueryRows::try_from_named_rows(output_schema.clone(), output)?,
        blocking_operator_memory_reports: observer.reports.into_inner(),
    })
}

fn ensure_order_value_hydrated(value: &RelationalValue) -> Result<&RelationalValue> {
    if matches!(value, RelationalValue::Overflow(_)) {
        return Err(HawDBError::Execution(
            "ORDER BY requires overflow hydration before qualification".to_string(),
        ));
    }
    Ok(value)
}

pub(super) fn consume_projected_batch(
    batch: BindingBatch,
    output: &mut Vec<Row>,
    payload_bytes: &mut usize,
    detection_limit: usize,
    limits: RelationalQueryLimits,
) -> Result<BatchControl> {
    for mut binding in batch {
        if output.len() >= detection_limit {
            return Ok(BatchControl::Stop);
        }
        strip_relational_sort_columns(&mut binding.values);
        push_relational_output(binding.values, output, payload_bytes, limits)?;
    }
    Ok(BatchControl::Continue)
}

pub(super) fn execute_relational_order(
    input_plan: &(),
    source: &mut dyn BindingBatchSource<()>,
    select: &SelectStatement,
    offset: usize,
    limit: usize,
    context: BlockingExecutionContext<'_>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    if limit == 0 {
        return Ok(BatchControl::Continue);
    }
    let items = select
        .order_by
        .iter()
        .enumerate()
        .map(|(ordinal, item)| SortItem {
            key: SortKey::Column(relational_sort_column(ordinal)),
            direction: match item.direction {
                SqlOrderDirection::Asc => SortDirection::Asc,
                SqlOrderDirection::Desc => SortDirection::Desc,
            },
        })
        .collect::<Vec<_>>();
    stream_top_n_batches(
        input_plan,
        &items,
        offset,
        limit,
        source,
        context,
        ExecutionLimit {
            output_rows: Some(limit),
        },
        emit,
    )
}

pub(super) fn relational_sort_column(ordinal: usize) -> String {
    format!("{RELATIONAL_SORT_COLUMN_PREFIX}{ordinal}")
}

pub(super) fn add_relational_order_keys(
    select: &SelectStatement,
    row: &BoundRow<'_>,
    projected: &mut Row,
) -> Result<()> {
    for (ordinal, item) in select.order_by.iter().enumerate() {
        let value = match resolve_relational_order_target(select, item)? {
            RelationalOrderTarget::InputColumn(column) => {
                relational_sort_value(resolve_column(row, column)?)?
            }
            RelationalOrderTarget::ProjectionColumn { alias, .. }
            | RelationalOrderTarget::ProjectionExpression { alias, .. } => {
                projected.get(alias).cloned().ok_or_else(|| {
                    HawDBError::Semantic(format!(
                        "relational ORDER BY alias {alias} is not projected"
                    ))
                })?
            }
        };
        projected.insert(
            relational_sort_column(ordinal),
            postgres_sort_key(value, item.direction, item.nulls),
        );
    }
    Ok(())
}

pub(super) fn strip_relational_sort_columns(row: &mut Row) {
    row.retain(|name, _| !name.starts_with(RELATIONAL_SORT_COLUMN_PREFIX));
}

pub(super) fn relational_sort_value(value: &RelationalValue) -> Result<Value> {
    match value {
        RelationalValue::Null => Ok(Value::Null),
        RelationalValue::Boolean(value) => Ok(Value::Bool(*value)),
        RelationalValue::BigInt(value) => Ok(Value::Int(*value)),
        RelationalValue::Decimal(value) => Ok(Value::Decimal(*value)),
        RelationalValue::DoublePrecision(value) => Ok(Value::Float(*value)),
        RelationalValue::Text(value) => Ok(Value::String(value.clone())),
        RelationalValue::Bytea(value) => Ok(Value::Binary(value.clone())),
        RelationalValue::Uuid(value) => Ok(Value::Uuid(*value)),
        RelationalValue::Vector(value) => Ok(Value::Vector(value.clone())),
        RelationalValue::Timestamp(value) => hawdb_core::sql_timestamp::local_value(value.get()),
        RelationalValue::TimestampTz(value) => hawdb_core::sql_timestamp::zoned_value(value.get()),
        RelationalValue::Overflow(_) => Err(HawDBError::Execution(
            "ORDER BY requires overflow hydration before qualification".to_string(),
        )),
    }
}

pub(super) fn postgres_sort_key(
    value: Value,
    direction: SqlOrderDirection,
    nulls: SqlNullOrder,
) -> Value {
    let is_null = value == Value::Null;
    let nulls_first = match nulls {
        SqlNullOrder::First => true,
        SqlNullOrder::Last => false,
        SqlNullOrder::DialectDefault => direction == SqlOrderDirection::Desc,
    };
    let null_rank = match direction {
        SqlOrderDirection::Asc => usize::from(!nulls_first),
        SqlOrderDirection::Desc => usize::from(nulls_first),
    };
    let rank = if is_null { null_rank } else { 1 - null_rank };
    Value::List(vec![Value::Int(rank as i64), value])
}

pub(super) fn projected_order_columns(
    select: &SelectStatement,
) -> Result<Vec<(String, hawdb_sql::SqlOrderItem)>> {
    select
        .order_by
        .iter()
        .map(|item| {
            let output =
                match resolve_relational_order_target(select, item)? {
                    RelationalOrderTarget::ProjectionColumn { alias, .. }
                    | RelationalOrderTarget::ProjectionExpression { alias, .. } => {
                        Some(alias.to_string())
                    }
                    RelationalOrderTarget::InputColumn(column) => select
                        .projection
                        .iter()
                        .find_map(|projection| match projection {
                            SelectProjection::Wildcard => Some(column.name.clone()),
                            SelectProjection::Expression {
                                expression:
                                    Expr {
                                        kind: ExprKind::Column(name),
                                        ..
                                    },
                                alias,
                                ..
                            } if name.name == column.name
                                && column.qualifier.as_deref().is_none_or(|qualifier| {
                                    name.qualifier.as_deref() == Some(qualifier)
                                        || select.from_table().name == qualifier
                                        || select.from_alias.as_deref() == Some(qualifier)
                                }) =>
                            {
                                Some(alias.clone().unwrap_or_else(|| name.name.clone()))
                            }
                            SelectProjection::Expression { .. } => None,
                        }),
                };
            output.map(|output| (output, item.clone())).ok_or_else(|| {
                HawDBError::Semantic(format!(
                    "SELECT DISTINCT requires ORDER BY column {} to appear in the projection",
                    item.expression
                        .as_column()
                        .expect("ORDER BY column was validated")
                        .name
                ))
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::super::{
        execute_select, physical::RelationalExecutionAdmission, prepare_relational_select,
        RelationalIndexReadMode, RelationalJoinEnumerationConfig, RelationalJoinPlanningContext,
        RelationalQueryReadModes, RelationalQueryResourceContext, RelationalRowReadMode,
        RelationalSqlStageTimings, SqlStatement,
    };
    use super::*;
    use crate::compile_relational_statement_sql;
    use hawdb_executor::ExecutionMemoryConfig;
    use hawdb_storage::relational::{
        RelationalHydrationBudget, RelationalIndexReadLimits, RelationalMutationLimits,
        RelationalOverflowConfig, RelationalRowPageSnapshotReadLimits,
    };
    use std::time::{SystemTime, UNIX_EPOCH};

    fn wide_limits() -> RelationalQueryLimits {
        RelationalQueryLimits {
            max_output_rows: 10_000,
            max_intermediate_rows: 10_000,
            max_output_payload_bytes: 16 * 1024 * 1024,
            max_candidate_work: 100_000,
            hydration: RelationalHydrationBudget::default(),
            index_read: RelationalIndexReadLimits::default(),
            row_read: RelationalRowPageSnapshotReadLimits::default(),
        }
    }

    fn run_sql_with_memory(
        state: &RelationalState,
        sql: &str,
        memory: &ExecutionMemoryConfig,
    ) -> Result<super::super::RelationalQueryOutput> {
        let prepared_sql = hawdb_sql::prepare_postgres_sql(sql).expect("parse sql");
        let SqlStatement::Select(select) = prepared_sql.statement else {
            panic!("expected SELECT");
        };
        let modes = RelationalQueryReadModes::new(
            RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
            RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
        );
        let prepared = prepare_relational_select(
            select,
            &[],
            state,
            modes,
            wide_limits(),
            RelationalJoinPlanningContext::default(),
            RelationalSqlStageTimings::default(),
        )?;
        let execution = prepared.execution.admit(
            state,
            modes,
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                wide_limits(),
                memory,
                None,
            ),
        )?;
        execute_select(&prepared, &[], execution)
    }

    fn seeded_state() -> RelationalState {
        let mut state = RelationalState::default();
        let create = "CREATE TABLE items (id BIGINT PRIMARY KEY, grp BIGINT, note TEXT)";
        let tx = compile_relational_statement_sql(create, &[], &state).expect("create table");
        state = state
            .stage_transaction(
                tx,
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .expect("stage create");
        for id in 0..80i64 {
            let grp = match id % 5 {
                0 => "NULL".to_string(),
                r => (r % 3).to_string(),
            };
            let sql = format!(
                "INSERT INTO items (id, grp, note) VALUES ({id}, {grp}, 'item_note_{id:03}_padding_text')"
            );
            let tx = compile_relational_statement_sql(&sql, &[], &state).expect("insert");
            state = state
                .stage_transaction(
                    tx,
                    RelationalMutationLimits::default(),
                    RelationalOverflowConfig::default(),
                )
                .expect("stage insert");
        }
        state
    }

    #[test]
    fn order_by_limit_offset_preserves_nulls_direction_and_tie_stability() {
        let state = seeded_state();
        let memory = ExecutionMemoryConfig::default();

        // Dialect default: DESC puts NULLs FIRST, ties preserve scan order (id ascending).
        let out = run_sql_with_memory(
            &state,
            "SELECT id, grp FROM items ORDER BY grp DESC LIMIT 6 OFFSET 14",
            &memory,
        )
        .expect("desc default");
        let full = run_sql_with_memory(
            &state,
            "SELECT id, grp FROM items ORDER BY grp DESC",
            &memory,
        )
        .expect("full desc default");
        let got: Vec<_> = out
            .rows
            .iter()
            .map(|r| (r["id"].clone(), r["grp"].clone()))
            .collect();
        let expected: Vec<_> = full
            .rows
            .iter()
            .skip(14)
            .take(6)
            .map(|r| (r["id"].clone(), r["grp"].clone()))
            .collect();
        assert_eq!(got, expected);

        // Explicit NULLS LAST with multi-column tie breaker.
        let out_last = run_sql_with_memory(
            &state,
            "SELECT id, grp FROM items ORDER BY grp DESC NULLS LAST, id DESC LIMIT 10 OFFSET 60",
            &memory,
        )
        .expect("desc nulls last");
        let full_last = run_sql_with_memory(
            &state,
            "SELECT id, grp FROM items ORDER BY grp DESC NULLS LAST, id DESC",
            &memory,
        )
        .expect("full desc nulls last");
        let got_last: Vec<_> = out_last
            .rows
            .iter()
            .map(|r| (r["id"].clone(), r["grp"].clone()))
            .collect();
        let expected_last: Vec<_> = full_last
            .rows
            .iter()
            .skip(60)
            .take(10)
            .map(|r| (r["id"].clone(), r["grp"].clone()))
            .collect();
        assert_eq!(got_last, expected_last);
        assert_eq!(got_last.last().unwrap().1, Value::Null);
    }

    #[test]
    fn order_by_limit_lazy_spills_multi_run_with_exact_results() {
        let state = seeded_state();
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let mut memory = ExecutionMemoryConfig {
            blocking_operator_bytes: NonZeroUsize::new(2048).unwrap(),
            max_spill_bytes: std::num::NonZeroU64::new(4 * 1024 * 1024).unwrap(),
            max_spill_runs: NonZeroUsize::new(128).unwrap(),
            max_total_spill_bytes: std::num::NonZeroU64::new(8 * 1024 * 1024).unwrap(),
            max_total_spill_runs: NonZeroUsize::new(256).unwrap(),
            min_spill_free_bytes: std::num::NonZeroU64::new(1).unwrap(),
            spill_directory: std::env::temp_dir().join(format!(
                "hawdb-sql-topn-lazy-spill-{}-{nonce}",
                std::process::id()
            )),
            ..ExecutionMemoryConfig::default()
        };
        let wide = ExecutionMemoryConfig::default();
        let expected = run_sql_with_memory(
            &state,
            "SELECT id, grp, note FROM items ORDER BY grp ASC NULLS FIRST, id DESC LIMIT 18 OFFSET 5",
            &wide,
        )
        .expect("in-memory expected");
        let spilled = run_sql_with_memory(
            &state,
            "SELECT id, grp, note FROM items ORDER BY grp ASC NULLS FIRST, id DESC LIMIT 18 OFFSET 5",
            &memory,
        )
        .expect("spilled");

        let got_rows: Vec<_> = spilled
            .rows
            .iter()
            .map(|r| (r["id"].clone(), r["grp"].clone(), r["note"].clone()))
            .collect();
        let exp_rows: Vec<_> = expected
            .rows
            .iter()
            .map(|r| (r["id"].clone(), r["grp"].clone(), r["note"].clone()))
            .collect();
        assert_eq!(got_rows, exp_rows);
        assert!(
            spilled
                .blocking_operator_memory_reports
                .iter()
                .any(|report| report.spill_run_count > 0),
            "expected TopNExec to spill under 2048-byte budget"
        );
        let _ = std::fs::remove_dir_all(&memory.spill_directory);
        // Also ensure oversized single item fails cleanly with TopNExec refusal.
        memory.blocking_operator_bytes = NonZeroUsize::new(64).unwrap();
        let err = run_sql_with_memory(
            &state,
            "SELECT id, grp FROM items ORDER BY note ASC LIMIT 5",
            &memory,
        )
        .expect_err("tiny budget must refuse");
        assert!(err.to_string().contains("blocking_operator_bytes"));
    }

    #[test]
    fn order_by_limit_rejects_unhydrated_overflow_even_for_discarded_rows() {
        let mut state = RelationalState::default();
        let tx = compile_relational_statement_sql(
            "CREATE TABLE blobs (id BIGINT PRIMARY KEY, body TEXT)",
            &[],
            &state,
        )
        .expect("create blobs");
        let overflow_cfg = RelationalOverflowConfig {
            threshold_bytes: 32,
            ..RelationalOverflowConfig::default()
        };
        state = state
            .stage_transaction(tx, RelationalMutationLimits::default(), overflow_cfg)
            .expect("stage create blobs");
        let big = "z".repeat(256);
        for (id, body) in [(1i64, "a".to_string()), (2, "b".to_string()), (3, big)] {
            let sql = format!("INSERT INTO blobs (id, body) VALUES ({id}, '{body}')");
            let tx = compile_relational_statement_sql(&sql, &[], &state).expect("insert blob");
            state = state
                .stage_transaction(tx, RelationalMutationLimits::default(), overflow_cfg)
                .expect("stage blob");
        }
        let overflow =
            RelationalValue::Overflow(hawdb_storage::relational::RelationalOverflowRef {
                digest: "00".repeat(32).parse().unwrap(),
                scalar_type: hawdb_storage::relational::RelationalScalarType::Text,
                compressed_bytes: 64,
                uncompressed_bytes: 256,
            });
        let err = ensure_order_value_hydrated(&overflow).expect_err("overflow must fail closed");
        assert_eq!(
            err.to_string(),
            "execution error: ORDER BY requires overflow hydration before qualification"
        );

        let memory = ExecutionMemoryConfig::default();
        let output = run_sql_with_memory(
            &state,
            "SELECT id, body FROM blobs ORDER BY body ASC LIMIT 1",
            &memory,
        )
        .expect("sql ORDER BY hydrates overflow column before ordering");
        assert_eq!(output.rows.len(), 1);
        assert_eq!(output.rows.iter().next().unwrap()["id"], Value::Int(1));
    }
}
