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
    ExecutionObserver, ExecutorBinding, ExternalTopN, HawDBError, NonZeroUsize,
    OperatorMemoryTracker, PlannedJoin, QueryMemoryClass, QueryMemoryLedger, QueryRows,
    QueryRowsBuilder, QuerySchema, RefCell, RelationalBaseAccess, RelationalIndexRuntime,
    RelationalKey, RelationalOrderTarget, RelationalPhysicalJoinExecution, RelationalPipelineState,
    RelationalQueryLimits, RelationalRowRuntime, RelationalSortRecord, RelationalState,
    RelationalTableSchema, RelationalValue, Result, Row, SelectProjection, SelectStatement,
    SortDirection, SortItem, SortKey, SqlColumnRef, SqlNullOrder, SqlOrderDirection, SqlPredicate,
    Value,
};
pub(super) use crate::query_output::push_relational_output;
use hawdb_sql::{Expr, ExprKind};
use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::hash::{BuildHasher, BuildHasherDefault, Hash, Hasher};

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
                    let mut control = output.push(binding, emit)?;
                    incoming.shrink(original_bytes);
                    if control == BatchControl::Continue && output.is_full() {
                        control = output.emit(emit)?;
                    }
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
        if select.order_by.is_empty()
            && let Some(columns) = distinct_column_projection(&select.projection, output_schema)
        {
            let pipeline_snapshot = pipeline.clone();
            let fast_scan = super::RelationalQueryScanContext {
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
            };
            let fast_env = super::RelationalExecutionEnv {
                limits,
                execution_memory: memory,
                memory_ledger,
            };
            let fast_request = DistinctFastRequest {
                output_schema,
                columns: &columns,
                offset,
                detection_limit,
                observer: &observer,
            };
            if let Some(rows) =
                execute_distinct_borrowed_in_memory(fast_request, fast_scan, pipeline, fast_env)?
            {
                return Ok(StreamingProjectionOutput {
                    rows,
                    blocking_operator_memory_reports: observer.reports.into_inner(),
                });
            }
            *pipeline = pipeline_snapshot;
        }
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
            let estimated_bytes = RelationalSortRecord::estimated_memory_bytes_for_build(
                sort_values,
                &order_specs,
                primary_keys,
            );
            order.push_lazy(
                estimated_bytes,
                |worst| {
                    RelationalSortRecord::compare_borrowed(sort_values, &order_specs, worst)
                        == std::cmp::Ordering::Less
                },
                || RelationalSortRecord::from_borrowed(sort_values, &order_specs, primary_keys),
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

const INLINE_DISTINCT_KEY_COLS: usize = 8;

// Only the bucket map uses this identity hasher; full distinct keys are hashed
// with per-operator RandomState and collisions compare full key slices.
#[derive(Default)]
struct DistinctBucketHasher(u64);

impl Hasher for DistinctBucketHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = self.0.wrapping_mul(0x1000_0000_01b3) ^ u64::from(byte);
        }
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = value;
    }
}

enum DistinctFastBucket {
    Single(usize),
    Collisions(Vec<usize>),
}

// Conservative per-entry headroom mirroring `hash_entry_overhead` in executor
// `DistinctExec` so small blocking budgets fall back to spilling consistently.
const DISTINCT_FAST_ENTRY_OVERHEAD_BYTES: usize = std::mem::size_of::<(u64, DistinctFastBucket)>()
    .saturating_add(1)
    .saturating_mul(4)
    .saturating_add(32);

struct DistinctFastRequest<'a> {
    output_schema: &'a QuerySchema,
    columns: &'a [&'a SqlColumnRef],
    offset: usize,
    detection_limit: usize,
    observer: &'a RelationalBlockingObserver,
}

fn distinct_column_projection<'a>(
    projection: &'a [SelectProjection],
    output_schema: &QuerySchema,
) -> Option<Vec<&'a SqlColumnRef>> {
    if projection.is_empty() || projection.len() != output_schema.len() {
        return None;
    }
    let schema_names = output_schema.columns();
    let mut columns = Vec::with_capacity(projection.len());
    for (index, item) in projection.iter().enumerate() {
        let SelectProjection::Expression {
            expression:
                Expr {
                    kind: ExprKind::Column(column),
                    ..
                },
            alias,
        } = item
        else {
            return None;
        };
        let out_name = alias.as_deref().unwrap_or(column.name.as_str());
        if out_name.starts_with(RELATIONAL_SORT_COLUMN_PREFIX)
            || schema_names[index] != out_name
            || schema_names[..index].iter().any(|prev| prev == out_name)
        {
            return None;
        }
        columns.push(column);
    }
    Some(columns)
}

fn distinct_value_heap_bytes(value: &RelationalValue) -> usize {
    match value {
        RelationalValue::Text(s) => s.len(),
        RelationalValue::Bytea(b) => b.len(),
        RelationalValue::Vector(v) => v.encoded().len(),
        _ => 0,
    }
}

fn hash_distinct_key(hasher: &RandomState, key: &[&RelationalValue]) -> u64 {
    let mut state = hasher.build_hasher();
    key.len().hash(&mut state);
    for value in key {
        (*value).hash(&mut state);
    }
    state.finish()
}

fn distinct_bucket_contains(
    buckets: &HashMap<u64, DistinctFastBucket, BuildHasherDefault<DistinctBucketHasher>>,
    flat_values: &[RelationalValue],
    width: usize,
    hash: u64,
    key: &[&RelationalValue],
) -> bool {
    let Some(bucket) = buckets.get(&hash) else {
        return false;
    };
    let matches = |index: usize| {
        let start = index * width;
        flat_values[start..start + width]
            .iter()
            .zip(key.iter().copied())
            .all(|(left, right)| left == right)
    };
    match bucket {
        DistinctFastBucket::Single(index) => matches(*index),
        DistinctFastBucket::Collisions(indices) => indices.iter().copied().any(matches),
    }
}

fn insert_distinct_bucket(
    buckets: &mut HashMap<u64, DistinctFastBucket, BuildHasherDefault<DistinctBucketHasher>>,
    hash: u64,
    index: usize,
) {
    match buckets.entry(hash) {
        std::collections::hash_map::Entry::Vacant(entry) => {
            entry.insert(DistinctFastBucket::Single(index));
        }
        std::collections::hash_map::Entry::Occupied(mut entry) => match entry.get_mut() {
            DistinctFastBucket::Single(existing) => {
                let existing = *existing;
                *entry.get_mut() = DistinctFastBucket::Collisions(vec![existing, index]);
            }
            DistinctFastBucket::Collisions(indices) => {
                indices.push(index);
            }
        },
    }
}

fn relational_value_into_value(value: RelationalValue) -> Result<Value> {
    match value {
        RelationalValue::Null => Ok(Value::Null),
        RelationalValue::Boolean(value) => Ok(Value::Bool(value)),
        RelationalValue::BigInt(value) => Ok(Value::Int(value)),
        RelationalValue::Decimal(value) => Ok(Value::Decimal(value)),
        RelationalValue::DoublePrecision(value) => Ok(Value::Float(value)),
        RelationalValue::Text(value) => Ok(Value::String(value)),
        RelationalValue::Bytea(value) => Ok(Value::Binary(value)),
        RelationalValue::Uuid(value) => Ok(Value::Uuid(value)),
        RelationalValue::Vector(value) => Ok(Value::Vector(value)),
        RelationalValue::Timestamp(value) => hawdb_core::sql_timestamp::local_value(value.get()),
        RelationalValue::TimestampTz(value) => hawdb_core::sql_timestamp::zoned_value(value.get()),
        RelationalValue::Overflow(_) => Err(HawDBError::Execution(
            "overflow value reached projection without hydration".to_string(),
        )),
    }
}

fn validate_distinct_fast_value(value: &RelationalValue) -> bool {
    match value {
        RelationalValue::Overflow(_) => false,
        RelationalValue::Timestamp(ts) => hawdb_core::sql_timestamp::local_value(ts.get()).is_ok(),
        RelationalValue::TimestampTz(ts) => {
            hawdb_core::sql_timestamp::zoned_value(ts.get()).is_ok()
        }
        _ => true,
    }
}

/// Fast path for `SELECT DISTINCT col1, col2, ...` without `ORDER BY` (#2341).
///
/// Deduplicates borrowed `&RelationalValue` tuples directly into a flat-stride
/// in-memory table so duplicate rows skip `Row` (`BTreeMap`) construction, column
/// name clones, and `RelationalValue -> Value` conversion. Falls back cleanly
/// (`Ok(None)`) whenever an overflow/unconvertible value appears, a single row
/// exceeds `batch_payload_bytes`, or operator memory exceeds its budget so
/// `stream_distinct_batches` handles spilling and canonical errors identically.
fn execute_distinct_borrowed_in_memory<'a>(
    request: DistinctFastRequest<'_>,
    scan: super::RelationalQueryScanContext<
        'a,
        '_,
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    pipeline: &mut RelationalPipelineState<'a>,
    env: super::RelationalExecutionEnv<'_>,
) -> Result<Option<QueryRows>> {
    let DistinctFastRequest {
        output_schema,
        columns,
        offset,
        detection_limit,
        observer,
    } = request;
    let super::RelationalExecutionEnv {
        limits,
        execution_memory: memory,
        memory_ledger,
    } = env;
    let width = columns.len();
    let stop_at = offset.saturating_add(detection_limit);
    let task_context = pipeline.task_context;
    let schema_names = output_schema.columns();
    let row_name_bytes = schema_names
        .iter()
        .fold(0usize, |total, name| total.saturating_add(name.len()));
    let schema_bytes =
        schema_names
            .iter()
            .fold(std::mem::size_of::<Vec<String>>(), |total, name| {
                total
                    .saturating_add(std::mem::size_of::<String>())
                    .saturating_add(name.len())
            });
    let binding_base_bytes =
        schema_names
            .iter()
            .fold(std::mem::size_of::<ExecutorBinding>(), |total, name| {
                total
                    .saturating_add(name.len())
                    .saturating_add(6 * std::mem::size_of::<usize>())
            });
    let row_limit = memory.batch_payload_bytes.get();
    let mut tracker = OperatorMemoryTracker::with_account(
        memory.blocking_operator_bytes,
        memory_ledger.account(
            QueryMemoryClass::BlockingState,
            "DistinctExec",
            memory.blocking_operator_bytes,
        ),
    );
    let hasher = RandomState::new();
    let mut buckets: HashMap<u64, DistinctFastBucket, BuildHasherDefault<DistinctBucketHasher>> =
        HashMap::with_hasher(BuildHasherDefault::default());
    let mut flat_values: Vec<RelationalValue> = Vec::new();
    let mut unique_count = 0usize;
    let mut input_rows = 0usize;
    let mut fallback = false;

    if stop_at > 0 {
        visit_relational_rows(scan, pipeline, &mut |row| {
            input_rows = input_rows.saturating_add(1);
            let mut inline_refs = [&RelationalValue::Null; INLINE_DISTINCT_KEY_COLS];
            let mut overflow_refs = Vec::new();
            let key_refs: &[&RelationalValue] = if width <= INLINE_DISTINCT_KEY_COLS {
                for (slot, column) in inline_refs.iter_mut().zip(columns.iter()) {
                    let value = resolve_column(&row, column)?;
                    if matches!(value, RelationalValue::Overflow(_)) {
                        fallback = true;
                        return Ok(false);
                    }
                    *slot = value;
                }
                &inline_refs[..width]
            } else {
                overflow_refs.reserve(width);
                for column in columns {
                    let value = resolve_column(&row, column)?;
                    if matches!(value, RelationalValue::Overflow(_)) {
                        fallback = true;
                        return Ok(false);
                    }
                    overflow_refs.push(value);
                }
                overflow_refs.as_slice()
            };
            let hash = hash_distinct_key(&hasher, key_refs);
            if distinct_bucket_contains(&buckets, &flat_values, width, hash, key_refs) {
                return Ok(true);
            }
            let mut payload_bytes = 0usize;
            let mut heap_bytes = 0usize;
            for &value in key_refs {
                if !validate_distinct_fast_value(value) {
                    fallback = true;
                    return Ok(false);
                }
                payload_bytes = payload_bytes.saturating_add(value.estimated_payload_bytes());
                heap_bytes = heap_bytes.saturating_add(distinct_value_heap_bytes(value));
            }
            let estimated_binding_bytes = binding_base_bytes.saturating_add(payload_bytes);
            if estimated_binding_bytes > row_limit {
                fallback = true;
                return Ok(false);
            }
            let mut entry_bytes = width
                .saturating_mul(std::mem::size_of::<RelationalValue>())
                .saturating_add(DISTINCT_FAST_ENTRY_OVERHEAD_BYTES)
                .saturating_add(heap_bytes);
            if unique_count == 0 {
                entry_bytes = entry_bytes.saturating_add(schema_bytes);
            }
            if tracker.should_spill(entry_bytes, task_context) {
                fallback = true;
                return Ok(false);
            }
            if tracker.try_charge(entry_bytes).is_err() {
                fallback = true;
                return Ok(false);
            }
            let index = unique_count;
            flat_values.reserve(width);
            for &value in key_refs {
                flat_values.push(value.clone());
            }
            insert_distinct_bucket(&mut buckets, hash, index);
            unique_count = unique_count.saturating_add(1);
            Ok(unique_count < stop_at)
        })?;
    }

    if fallback {
        drop(buckets);
        drop(flat_values);
        tracker.reset();
        return Ok(None);
    }

    hawdb_executor::pipeline::runtime_checkpoint(task_context)?;
    drop(buckets);
    let peak_bytes = tracker.peak_bytes;
    let emit_start = offset.min(unique_count);
    let emit_end = emit_start.saturating_add(detection_limit).min(unique_count);
    let emit_count = emit_end.saturating_sub(emit_start);
    let mut builder = QueryRowsBuilder::with_schema(
        output_schema.clone(),
        emit_count.min(limits.max_output_rows),
    );
    let mut emit_row = Vec::with_capacity(width);
    let mut payload_bytes = 0usize;
    let mut drain = flat_values
        .into_iter()
        .skip(emit_start.saturating_mul(width));
    for emitted in 0..emit_count {
        hawdb_executor::pipeline::runtime_checkpoint(task_context)?;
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
        emit_row.clear();
        let mut row_payload = row_name_bytes;
        for _ in 0..width {
            let value =
                relational_value_into_value(drain.next().expect("flat distinct row value"))?;
            row_payload =
                row_payload.saturating_add(hawdb_executor::binding::value_payload_bytes(&value));
            emit_row.push(value);
        }
        if payload_bytes.saturating_add(row_payload) > limits.max_output_payload_bytes {
            return Err(HawDBError::read_budget_exceeded(
                hawdb_core::ReadBudgetResource::PayloadBytes,
                limits.max_output_payload_bytes,
                format!(
                    "relational SQL output exceeds max_output_payload_bytes {}",
                    limits.max_output_payload_bytes
                ),
            ));
        }
        payload_bytes = payload_bytes.saturating_add(row_payload);
        builder.push_values(emit_row.drain(..))?;
    }
    tracker.reset();
    observer.record_blocking_memory_report(hawdb_executor::blocking::in_memory_report(
        "DistinctExec",
        &tracker,
        peak_bytes,
        input_rows,
        memory,
    ));
    Ok(Some(builder.finish()))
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
            // Compact 24 B InlineScalar sort records fit 23 entries inside the old 2048 B cap;
            // 384 B stays above the 272 B input-row admission check while forcing multi-run spill.
            blocking_operator_bytes: NonZeroUsize::new(384).unwrap(),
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
            "expected TopNExec to spill under 384-byte budget"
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

    #[test]
    fn distinct_borrowed_fast_path_matches_special_values_nulls_and_limits() {
        let mut state = RelationalState::default();
        let create = "CREATE TABLE dvals (id BIGINT PRIMARY KEY, grp BIGINT, f DOUBLE PRECISION, d DECIMAL(10, 2), s TEXT)";
        let tx = compile_relational_statement_sql(create, &[], &state).expect("create dvals");
        state = state
            .stage_transaction(
                tx,
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .expect("stage create dvals");
        let nan_a = f64::from_bits(0x7ff8_0000_0000_0001);
        let nan_b = f64::from_bits(0x7ff8_0000_0000_0002);
        let rows = [
            (1, Some(1), 0.0, "1.0", Some("alpha")),
            (2, Some(1), 0.0, "1.00", Some("alpha")),
            (3, Some(1), -0.0, "1.00", Some("alpha")),
            (4, Some(1), nan_a, "2.50", Some("beta")),
            (5, Some(1), nan_a, "2.5", Some("beta")),
            (6, Some(1), nan_b, "2.50", Some("beta")),
            (7, None, 1.0, "0.00", None),
            (8, None, 1.0, "0.0", None),
            (9, Some(2), 3.0, "4.20", Some("gamma")),
            (10, Some(2), 3.0, "4.20", Some("gamma")),
        ];
        for &(id, grp, f, d, s) in &rows {
            let dec: hawdb_core::Decimal = d.parse().expect("decimal");
            let params = [
                Value::Int(id),
                grp.map_or(Value::Null, Value::Int),
                Value::Float(f),
                Value::Decimal(dec),
                s.map_or(Value::Null, |v| Value::String(v.to_string())),
            ];
            let tx = compile_relational_statement_sql(
                "INSERT INTO dvals (id, grp, f, d, s) VALUES ($1, $2, $3, $4, $5)",
                &params,
                &state,
            )
            .expect("insert dvals");
            state = state
                .stage_transaction(
                    tx,
                    RelationalMutationLimits::default(),
                    RelationalOverflowConfig::default(),
                )
                .expect("stage dvals");
        }
        let memory = ExecutionMemoryConfig::default();
        // Fast path: 10 input rows collapse to 6 distinct rows:
        // (1, +0.0, 1.0, "alpha"), (1, -0.0, 1.0, "alpha"),
        // (1, nan_a, 2.5, "beta"), (1, nan_b, 2.5, "beta"),
        // (NULL, 1.0, 0.0, NULL), (2, 3.0, 4.2, "gamma").
        let out = run_sql_with_memory(&state, "SELECT DISTINCT grp, f, d, s FROM dvals", &memory)
            .expect("distinct special values");
        assert_eq!(out.rows.len(), 6);
        let report = out
            .blocking_operator_memory_reports
            .iter()
            .find(|r| r.operator == "DistinctExec")
            .expect("DistinctExec report");
        assert_eq!(report.spill_run_count, 0);
        assert_eq!(report.input_rows, 10);

        // Compare exact multiset/order against legacy path (forced via ORDER BY or aliased expr).
        let aliased = run_sql_with_memory(
            &state,
            "SELECT DISTINCT grp AS g1, grp AS g2, s FROM dvals",
            &memory,
        )
        .expect("duplicate column ref with distinct aliases");
        // (1, "alpha"), (1, "beta"), (NULL, NULL), (2, "gamma") = 4 distinct rows.
        assert_eq!(aliased.rows.len(), 4);

        // LIMIT / OFFSET parity (first-arrival order is deterministic for full table scan).
        let paged = run_sql_with_memory(
            &state,
            "SELECT DISTINCT grp, f, d, s FROM dvals LIMIT 2 OFFSET 2",
            &memory,
        )
        .expect("paged distinct");
        let all_vec: Vec<_> = out
            .rows
            .iter()
            .map(|r| {
                (
                    r["grp"].clone(),
                    r["f"].clone(),
                    r["d"].clone(),
                    r["s"].clone(),
                )
            })
            .collect();
        let paged_vec: Vec<_> = paged
            .rows
            .iter()
            .map(|r| {
                (
                    r["grp"].clone(),
                    r["f"].clone(),
                    r["d"].clone(),
                    r["s"].clone(),
                )
            })
            .collect();
        assert_eq!(paged_vec, all_vec[2..4].to_vec());

        // LIMIT 0 short-circuits with zero rows and zero operator reports
        // (matching `execute_blocking_projection` before `DistinctExec` runs).
        let zero =
            run_sql_with_memory(&state, "SELECT DISTINCT grp, s FROM dvals LIMIT 0", &memory)
                .expect("limit 0");
        assert_eq!(zero.rows.len(), 0);
        assert_eq!(zero.rows.schema().columns(), &["grp", "s"]);
        assert!(zero.blocking_operator_memory_reports.is_empty());

        // OFFSET past end yields empty rows with exact schema.
        let past_end = run_sql_with_memory(
            &state,
            "SELECT DISTINCT grp, s FROM dvals LIMIT 5 OFFSET 50",
            &memory,
        )
        .expect("offset past end");
        assert_eq!(past_end.rows.len(), 0);
        assert_eq!(past_end.rows.schema().columns(), &["grp", "s"]);

        // > 8 columns exercises heap `overflow_refs`.
        let wide_out = run_sql_with_memory(
            &state,
            "SELECT DISTINCT grp AS c0, f AS c1, d AS c2, s AS c3, grp AS c4, f AS c5, d AS c6, s AS c7, grp AS c8 FROM dvals",
            &memory,
        )
        .expect("9-column distinct");
        assert_eq!(wide_out.rows.len(), 6);
    }

    #[test]
    fn distinct_borrowed_fast_path_spills_and_preserves_budget_errors() {
        let state = seeded_state();
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let spill_dir = std::env::temp_dir().join(format!(
            "hawdb-sql-distinct-fast-spill-{}-{nonce}",
            std::process::id()
        ));
        let spill_memory = ExecutionMemoryConfig {
            blocking_operator_bytes: NonZeroUsize::new(1024).unwrap(),
            max_spill_bytes: std::num::NonZeroU64::new(4 * 1024 * 1024).unwrap(),
            max_spill_runs: NonZeroUsize::new(128).unwrap(),
            max_total_spill_bytes: std::num::NonZeroU64::new(8 * 1024 * 1024).unwrap(),
            max_total_spill_runs: NonZeroUsize::new(256).unwrap(),
            min_spill_free_bytes: std::num::NonZeroU64::new(1).unwrap(),
            spill_directory: spill_dir.clone(),
            ..ExecutionMemoryConfig::default()
        };
        let wide = ExecutionMemoryConfig::default();
        let expected = run_sql_with_memory(&state, "SELECT DISTINCT grp, note FROM items", &wide)
            .expect("fast");
        let spilled = run_sql_with_memory(
            &state,
            "SELECT DISTINCT grp, note FROM items",
            &spill_memory,
        )
        .expect("spilled fallback");
        let mut exp_vals: Vec<_> = expected
            .rows
            .iter()
            .map(|r| (r["grp"].clone(), r["note"].clone()))
            .collect();
        let mut got_vals: Vec<_> = spilled
            .rows
            .iter()
            .map(|r| (r["grp"].clone(), r["note"].clone()))
            .collect();
        exp_vals.sort();
        got_vals.sort();
        assert_eq!(got_vals, exp_vals);
        assert!(spilled
            .blocking_operator_memory_reports
            .iter()
            .any(|r| r.operator == "DistinctExec" && r.spill_run_count > 0));
        let _ = std::fs::remove_dir_all(&spill_dir);

        // Tiny batch_payload_bytes falls back cleanly and returns the canonical error.
        let tiny_batch = ExecutionMemoryConfig {
            batch_payload_bytes: NonZeroUsize::new(32).unwrap(),
            ..ExecutionMemoryConfig::default()
        };
        let err = run_sql_with_memory(&state, "SELECT DISTINCT grp, note FROM items", &tiny_batch)
            .expect_err("tiny batch_payload_bytes must fail");
        assert!(
            err.to_string().contains("batch_payload_bytes"),
            "unexpected error: {err}"
        );

        // max_output_rows budget error parity.
        let mut row_limits = wide_limits();
        row_limits.max_output_rows = 2;
        let prepared_sql =
            hawdb_sql::prepare_postgres_sql("SELECT DISTINCT grp FROM items").expect("parse");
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
            &state,
            modes,
            row_limits,
            RelationalJoinPlanningContext::default(),
            RelationalSqlStageTimings::default(),
        )
        .expect("prepare");
        let execution = prepared
            .execution
            .admit(
                &state,
                modes,
                RelationalQueryResourceContext::new(
                    RelationalJoinEnumerationConfig::default(),
                    row_limits,
                    &wide,
                    None,
                ),
            )
            .expect("admit");
        let err = execute_select(&prepared, &[], execution)
            .expect_err("max_output_rows must fail closed");
        assert!(
            err.to_string().contains("max_output_rows"),
            "unexpected error: {err}"
        );

        // Unhydrated overflow value must fall back cleanly.
        let overflow =
            RelationalValue::Overflow(hawdb_storage::relational::RelationalOverflowRef {
                digest: "00".repeat(32).parse().unwrap(),
                scalar_type: hawdb_storage::relational::RelationalScalarType::Text,
                compressed_bytes: 64,
                uncompressed_bytes: 256,
            });
        assert!(!validate_distinct_fast_value(&overflow));
    }

    fn run_sql_with_limits_and_context(
        state: &RelationalState,
        sql: &str,
        memory: &ExecutionMemoryConfig,
        limits: RelationalQueryLimits,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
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
            limits,
            RelationalJoinPlanningContext::default(),
            RelationalSqlStageTimings::default(),
        )?;
        let execution = prepared.execution.admit(
            state,
            modes,
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                limits,
                memory,
                task_context,
            ),
        )?;
        execute_select(&prepared, &[], execution)
    }

    #[test]
    fn distinct_borrowed_fast_path_spills_under_lowered_elastic_target() {
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };

        #[derive(Debug)]
        struct LoweredTarget {
            soft_target_bytes: u64,
            drop_after_samples: usize,
            samples: AtomicUsize,
            reclaims: AtomicUsize,
        }

        impl hawdb_core::RuntimeMemoryTarget for LoweredTarget {
            fn target_bytes(&self, hard_limit: u64) -> u64 {
                let sample = self.samples.fetch_add(1, Ordering::Relaxed);
                if sample < self.drop_after_samples {
                    hard_limit
                } else {
                    self.soft_target_bytes.min(hard_limit)
                }
            }

            fn reclaim_unused(&self) -> u64 {
                self.reclaims.fetch_add(1, Ordering::Relaxed);
                0
            }
        }

        let mut state = RelationalState::default();
        let create = "CREATE TABLE elastic_items (id BIGINT PRIMARY KEY, grp BIGINT, note TEXT)";
        let tx = compile_relational_statement_sql(create, &[], &state).expect("create table");
        state = state
            .stage_transaction(
                tx,
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .expect("stage create");
        let pad = "p".repeat(256);
        for id in 0..140i64 {
            let sql = format!(
                "INSERT INTO elastic_items (id, grp, note) VALUES ({id}, {id}, '{pad}_{id:04}')"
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

        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let spill_dir = std::env::temp_dir().join(format!(
            "hawdb-sql-distinct-elastic-{}-{nonce}",
            std::process::id()
        ));
        let memory = ExecutionMemoryConfig {
            // Hard cap far above the ~50 KiB distinct table so only a lowered
            // elastic soft target can trigger fallback spilling.
            blocking_operator_bytes: NonZeroUsize::new(512 * 1024).unwrap(),
            max_spill_bytes: std::num::NonZeroU64::new(4 * 1024 * 1024).unwrap(),
            max_spill_runs: NonZeroUsize::new(128).unwrap(),
            max_total_spill_bytes: std::num::NonZeroU64::new(8 * 1024 * 1024).unwrap(),
            max_total_spill_runs: NonZeroUsize::new(256).unwrap(),
            min_spill_free_bytes: std::num::NonZeroU64::new(1).unwrap(),
            spill_directory: spill_dir.clone(),
            ..ExecutionMemoryConfig::default()
        };

        let sql = "SELECT DISTINCT grp, note FROM elastic_items";
        let ungoverned = run_sql_with_limits_and_context(&state, sql, &memory, wide_limits(), None)
            .expect("ungoverned distinct stays in memory");
        assert_eq!(ungoverned.rows.len(), 140);
        let ungoverned_report = ungoverned
            .blocking_operator_memory_reports
            .iter()
            .find(|r| r.operator == "DistinctExec")
            .expect("ungoverned DistinctExec report");
        assert_eq!(ungoverned_report.spill_run_count, 0);
        assert!(ungoverned_report.peak_tracked_bytes < memory.blocking_operator_bytes.get());

        let mut expected: Vec<_> = ungoverned
            .rows
            .iter()
            .map(|r| (r["grp"].clone(), r["note"].clone()))
            .collect();
        expected.sort();

        // Immediate lowered soft target below the 512 KiB hard cap must fall back and spill.
        let immediate_target = Arc::new(LoweredTarget {
            soft_target_bytes: 8 * 1024,
            drop_after_samples: 0,
            samples: AtomicUsize::new(0),
            reclaims: AtomicUsize::new(0),
        });
        let task_context =
            hawdb_core::RuntimeTaskContext::default()
                .with_memory_target(
                    Arc::clone(&immediate_target) as Arc<dyn hawdb_core::RuntimeMemoryTarget>
                );
        let spilled = run_sql_with_limits_and_context(
            &state,
            sql,
            &memory,
            wide_limits(),
            Some(&task_context),
        )
        .expect("lowered soft target must spill cleanly");
        assert!(immediate_target.reclaims.load(Ordering::Relaxed) >= 1);
        assert!(spilled
            .blocking_operator_memory_reports
            .iter()
            .any(|r| r.operator == "DistinctExec" && r.spill_run_count > 0));
        let mut got: Vec<_> = spilled
            .rows
            .iter()
            .map(|r| (r["grp"].clone(), r["note"].clone()))
            .collect();
        got.sort();
        assert_eq!(got, expected);

        // Dynamic mid-scan drop: first sample sees the full hard cap, second sample
        // (after MEMORY_TARGET_SAMPLE_INTERVAL unique rows) drops to 8 KiB.
        let dynamic_target = Arc::new(LoweredTarget {
            soft_target_bytes: 8 * 1024,
            drop_after_samples: 1,
            samples: AtomicUsize::new(0),
            reclaims: AtomicUsize::new(0),
        });
        let dynamic_context = hawdb_core::RuntimeTaskContext::default().with_memory_target(
            Arc::clone(&dynamic_target) as Arc<dyn hawdb_core::RuntimeMemoryTarget>,
        );
        let spilled_dynamic = run_sql_with_limits_and_context(
            &state,
            sql,
            &memory,
            wide_limits(),
            Some(&dynamic_context),
        )
        .expect("mid-scan lowered target must spill cleanly");
        assert!(dynamic_target.samples.load(Ordering::Relaxed) >= 2);
        assert!(spilled_dynamic
            .blocking_operator_memory_reports
            .iter()
            .any(|r| r.operator == "DistinctExec" && r.spill_run_count > 0));
        let mut got_dynamic: Vec<_> = spilled_dynamic
            .rows
            .iter()
            .map(|r| (r["grp"].clone(), r["note"].clone()))
            .collect();
        got_dynamic.sort();
        assert_eq!(got_dynamic, expected);

        let _ = std::fs::remove_dir_all(&spill_dir);
    }

    #[test]
    fn distinct_borrowed_fast_path_honors_post_scan_cancellation() {
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };

        #[derive(Debug)]
        struct CancelDuringScanTarget {
            cancellation: hawdb_core::RuntimeCancellationToken,
            triggered: AtomicUsize,
        }

        impl hawdb_core::RuntimeMemoryTarget for CancelDuringScanTarget {
            fn target_bytes(&self, hard_limit: u64) -> u64 {
                if self.triggered.fetch_add(1, Ordering::Relaxed) == 0 {
                    self.cancellation.cancel();
                }
                hard_limit
            }
        }

        // 16 distinct rows is far below default batch_rows (1024), so the scan
        // finishes without hitting the per-batch scan checkpoint. Setting
        // max_output_rows = 1 proves cancellation is observed inside the
        // post-scan materialization phase (returning RuntimeTaskStopped rather
        // than ReadBudgetExceeded from the output loop or Ok from completion).
        let mut state = RelationalState::default();
        let create = "CREATE TABLE cancel_items (id BIGINT PRIMARY KEY, grp BIGINT, note TEXT)";
        let tx = compile_relational_statement_sql(create, &[], &state).expect("create table");
        state = state
            .stage_transaction(
                tx,
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .expect("stage create");
        for id in 0..16i64 {
            let sql = format!(
                "INSERT INTO cancel_items (id, grp, note) VALUES ({id}, {id}, 'row_{id:02}')"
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

        let memory = ExecutionMemoryConfig::default();
        let cancellation = hawdb_core::RuntimeCancellationToken::new();
        let trigger = Arc::new(CancelDuringScanTarget {
            cancellation: cancellation.clone(),
            triggered: AtomicUsize::new(0),
        });
        let task_context = hawdb_core::RuntimeTaskContext::without_deadline(cancellation)
            .with_memory_target(Arc::clone(&trigger) as Arc<dyn hawdb_core::RuntimeMemoryTarget>);
        let mut tight_output = wide_limits();
        tight_output.max_output_rows = 1;

        let err = run_sql_with_limits_and_context(
            &state,
            "SELECT DISTINCT grp, note FROM cancel_items",
            &memory,
            tight_output,
            Some(&task_context),
        )
        .expect_err("post-scan cancellation must stop before output completes");
        assert_eq!(trigger.triggered.load(Ordering::Relaxed), 1);
        assert!(
            matches!(err, HawDBError::RuntimeTaskStopped(_)),
            "expected RuntimeTaskStopped before output budget error, got: {err:?}"
        );

        // Zero-row post-scan output (OFFSET past unique count) must also observe
        // the entry checkpoint.
        let cancellation_empty = hawdb_core::RuntimeCancellationToken::new();
        let trigger_empty = Arc::new(CancelDuringScanTarget {
            cancellation: cancellation_empty.clone(),
            triggered: AtomicUsize::new(0),
        });
        let task_context_empty =
            hawdb_core::RuntimeTaskContext::without_deadline(cancellation_empty)
                .with_memory_target(
                    Arc::clone(&trigger_empty) as Arc<dyn hawdb_core::RuntimeMemoryTarget>
                );
        let err_empty = run_sql_with_limits_and_context(
            &state,
            "SELECT DISTINCT grp, note FROM cancel_items LIMIT 5 OFFSET 50",
            &memory,
            wide_limits(),
            Some(&task_context_empty),
        )
        .expect_err("post-scan cancellation must stop empty-slice output too");
        assert_eq!(trigger_empty.triggered.load(Ordering::Relaxed), 1);
        assert!(
            matches!(err_empty, HawDBError::RuntimeTaskStopped(_)),
            "expected RuntimeTaskStopped on empty-slice output, got: {err_empty:?}"
        );
    }

    #[test]
    fn distinct_ordering_copies_never_exceed_batch_rows_and_preserve_order() {
        const BATCH: usize = 8;

        /// Feeds the source under test in `chunk`-sized input batches.
        struct Input {
            rows: Vec<ExecutorBinding>,
            chunk: usize,
        }
        impl BindingBatchSource<()> for Input {
            fn execute(
                &mut self,
                _: &(),
                _: ExecutionLimit,
                emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
            ) -> Result<BatchControl> {
                for chunk in self.rows.chunks(self.chunk) {
                    if emit(chunk.to_vec())? == BatchControl::Stop {
                        return Ok(BatchControl::Stop);
                    }
                }
                Ok(BatchControl::Continue)
            }
        }

        let select = match hawdb_sql::prepare_postgres_sql("SELECT DISTINCT id FROM t ORDER BY id")
            .unwrap()
            .statement
        {
            SqlStatement::Select(select) => select,
            other => panic!("expected SELECT, got {other:?}"),
        };
        let order_columns = projected_order_columns(&select).unwrap();
        let memory = ExecutionMemoryConfig {
            batch_rows: std::num::NonZeroUsize::new(BATCH).unwrap(),
            ..ExecutionMemoryConfig::default()
        };
        // Empty, exactly one and two batches, one row over, and many partial batches.
        for count in [0, BATCH, 2 * BATCH, 2 * BATCH + 1, 101] {
            let rows: Vec<_> = (0..count)
                .map(|id| {
                    ExecutorBinding::values(std::collections::BTreeMap::from([(
                        "id".to_owned(),
                        Value::Int(id as i64),
                    )]))
                })
                .collect();
            // Input batch boundaries that do not line up with the output ones.
            for (chunk, stop_after) in [(3, None), (BATCH, None), (64, None), (3, Some(1))] {
                let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
                let mut input = Input {
                    rows: rows.clone(),
                    chunk,
                };
                let mut source = ProjectedSortKeyBatchSource {
                    input: &mut input,
                    order_columns: &order_columns,
                    memory: &memory,
                    memory_ledger: &ledger,
                };
                let mut sizes = Vec::new();
                let mut seen = Vec::new();
                source
                    .execute(&(), ExecutionLimit::unlimited(), &mut |batch| {
                        sizes.push(batch.len());
                        seen.extend(
                            batch
                                .into_iter()
                                .map(|binding| binding.values.get("id").cloned().unwrap()),
                        );
                        Ok(if stop_after == Some(sizes.len()) {
                            BatchControl::Stop
                        } else {
                            BatchControl::Continue
                        })
                    })
                    .unwrap();
                let ids: Vec<_> = (0..count).map(|id| Value::Int(id as i64)).collect();
                let mut expected: Vec<usize> = ids.chunks(BATCH).map(<[_]>::len).collect();
                if let Some(batches) = stop_after {
                    expected.truncate(batches);
                }
                assert_eq!(sizes, expected, "count={count} chunk={chunk}");
                assert_eq!(seen, ids[..expected.iter().sum::<usize>()]);
                assert_eq!(ledger.snapshot().used_bytes, 0);
            }
        }
    }
}
