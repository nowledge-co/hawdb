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

use crate::field_plan::{
    order_by_uses_expression_alias, plan_relational_execution_field_plan,
    plan_relational_field_plan, projection_contains_aggregate, resolve_relational_order_target,
    RelationalOrderTarget,
};
use crate::index_runtime::{
    RelationalIndexReadMode, RelationalIndexRuntime, RelationalIndexStoreReader,
};
use crate::row_runtime::{
    RelationalReadRow, RelationalRowExecutionEvidence, RelationalRowReadMode, RelationalRowRuntime,
    RelationalRowSource, RelationalRowStoreReader,
};
use hawdb_core::time::Instant;
use hawdb_core::{Catalog, HawDBError, Result, Value};
use hawdb_executor::binding::map_payload_bytes;
use hawdb_executor::binding::Binding as ExecutorBinding;
use hawdb_executor::blocking::{
    stream_distinct_batches, stream_top_n_batches, BindingBatchSource, BlockingExecutionContext,
};
use hawdb_executor::external_order::ExternalTopN;
use hawdb_executor::kernel::OperatorMemoryTracker;
use hawdb_executor::observer::ExecutionObserver;
use hawdb_executor::pipeline::{AccountedBindingBatch, BatchControl, BindingBatch};
use hawdb_executor::Row;
use hawdb_executor::{
    BindingSchema, BlockingOperatorMemoryReport, ColumnVector, ColumnarBatch, ExecutionLimit,
    QueryMemoryClass, QueryMemoryLease, QueryMemoryLedger, QueryRows, QueryRowsBuilder,
    QuerySchema, RelationalRowLocator, SlotDescriptor, SlotId, SlotType,
};
use hawdb_expression::{BindingId, SortDirection, SortItem, SortKey};
use hawdb_optimizer::{
    select_relational_access_path_with_context, RelationalAccessCostContext,
    RelationalAccessPathDescriptor, RelationalAccessPathKind, RelationalJoinCostContexts,
    RelationalJoinEnumerationConfig, RelationalJoinPlanningDirective, RelationalJoinPlanningReason,
};
use hawdb_sql::{
    SelectProjection, SelectStatement, SqlColumnRef, SqlExpression, SqlFunctionArgument,
    SqlJoinKind, SqlNullOrder, SqlOrderDirection, SqlPredicate, SqlStatement, SqlValue,
};
use hawdb_storage::relational::RelationalHydrationBudget;
use hawdb_storage::relational::{
    relational_unique_index_name, RelationalIndexRangeScan, RelationalIndexScanDirection,
    RelationalKey, RelationalRow, RelationalScalarType, RelationalState, RelationalTableSchema,
    RelationalValue,
};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::num::NonZeroUsize;
use std::sync::Arc;

use hawdb_optimizer::{
    RelationalJoinPlanningOutcome, RelationalOperatorCardinalityProfile, RelationalOperatorId,
};
use hawdb_sql::timing::{elapsed_nanos, measure_nanos};
use hawdb_sql::{PreparedRelationalSql, RelationalSqlStageTimings};

mod join_order;
use crate::columnar_aggregate::ColumnarAggregateExecutor;
pub(super) use crate::locator::{
    RelationalLocatorLayout, RelationalRowSetLocator, RelationalSortKey, RelationalSortRecord,
};
use crate::predicate::BoundStreamingPredicate;
use crate::streaming_projection::BoundStreamingProjection;

pub mod search_projection;
pub mod text_search;
pub mod vector_index;
mod window;

mod access;
#[cfg(test)]
use access::RelationalProjectionAccessPlanning;
use access::{
    bound_join_key, choose_base_access, choose_join_access, collect_conjunctive_join_equalities,
    predicate_is_covered_by_access, projection_access_planning, visit_base_entries,
    visit_join_entries, RelationalBaseAccessPlanning, RelationalJoinAccessPlanning,
};

mod aggregate;
use aggregate::execute_aggregate_select;

mod compound;
pub(crate) use compound::recursive_cte_parts;

use crate::aggregate as having;
use crate::aggregate::{
    aggregate_group_base_memory_bytes, charge_aggregate_memory, AggregateProjectionState,
};

mod execution;
#[cfg(test)]
use execution::execute_select;
use execution::{execute_select_timed, explain_select};

mod explain;
use explain::format_relational_explain;

mod expression;
pub(crate) use expression::select_output_schema;
use expression::{
    account_intermediate, aggregate_filter_matches, bind_bound, bind_sql_value, predicate_truth,
    project_bound_row, projection_uses_non_aggregate_scalar_function, reject_non_public_schema,
    resolve_column, validate_scalar_expressions, value_to_relational_as,
};

mod join;
use join::{
    bound_row_resident_bytes, null_extended_tree_row, relational_key_resident_bytes,
    visit_tree_relation_entries, RelationalPhysicalJoinExecution,
};

mod join_hash;
use join_hash::visit_hash_join;

mod join_index;
use join_index::visit_batched_index_nested_loop;

mod join_merge;
use join_merge::visit_index_merge_join;

mod physical;
#[cfg(test)]
use physical::RelationalExecutionMemoryShape;
use physical::{
    planned_operator_cardinality_profiles_with_cost_contexts, PreparedRelationalAccessPlan,
    PreparedRelationalExecutionDescriptor, PreparedRelationalExecutionMode,
    PreparedRelationalSelect, RelationalAccessCandidate, RelationalBaseAccess,
    RelationalEquiJoinKeys, RelationalExecutionAdmission, RelationalJoinAccess,
    RelationalJoinAccessCandidate, RelationalPhysicalAccess, RelationalPhysicalJoinAlgorithm,
    RelationalPhysicalJoinNode, RelationalPhysicalJoinPlan, RelationalPhysicalOutputSchema,
    RelationalPhysicalRelation,
};

mod pipeline;
use pipeline::{
    build_binding_metas, project_typed_locator, relational_locator_layout,
    relational_physical_join_plan_locator_layout, typed_row_set_locator,
    visit_prepared_physical_join_plan_node, visit_relational_rows,
    with_typed_locator_bound_row_for_scan, with_typed_locator_bound_row_for_scan_with_metas,
    with_typed_locator_bound_row_mode, AccountedRelationalLocatorBatch, BindingMetaTable,
    PhysicalJoinTreeContext, PlannedJoin, RelationalExecutionEnv, RelationalPipelineState,
    RelationalQueryScanContext, RELATIONAL_ROW_LOCATOR_SLOT,
};

mod preparation;
#[cfg(test)]
use preparation::prepare_relational_select;
use preparation::{
    prepare_relational_select_with_snapshot, prepared_access_descriptors,
    RelationalQueryPlanningSnapshot,
};

mod projection;
mod projection_memory;
use projection::{
    execute_blocking_projection, push_relational_output, DistinctAggregateValueBatchSource,
    RelationalBlockingObserver, StreamingProjectionOutput,
};

mod streaming_projection;
use streaming_projection::{execute_ordered_index_projection, execute_streaming_projection};

#[cfg(test)]
mod tests;

pub use crate::query_output::{RelationalQueryLimits, RelationalQueryOutput};

/// Storage view required by the storage-neutral relational query runtime.
///
/// The embedded facade chooses and pins the concrete reader before execution.
/// This combines the existing row and index seams solely to keep one query
/// execution bound to one coherent storage view.
#[doc(hidden)]
pub trait RelationalQueryStoreReader:
    RelationalIndexStoreReader + RelationalRowStoreReader
{
}

impl<T> RelationalQueryStoreReader for T where
    T: RelationalIndexStoreReader + RelationalRowStoreReader
{
}

#[derive(Debug, Clone, Copy)]
#[doc(hidden)]
pub struct RelationalQueryResourceContext<'a> {
    join_planning: RelationalJoinPlanningContext,
    limits: RelationalQueryLimits,
    execution_memory: &'a hawdb_executor::ExecutionMemoryConfig,
    task_context: Option<&'a hawdb_core::RuntimeTaskContext>,
    memory_ledger: Option<&'a QueryMemoryLedger>,
    index_read_context:
        Option<&'a hawdb_storage::relational_index_view::RelationalIndexReadContext>,
}

impl<'a> RelationalQueryResourceContext<'a> {
    pub const fn new(
        join_enumeration: RelationalJoinEnumerationConfig,
        limits: RelationalQueryLimits,
        execution_memory: &'a hawdb_executor::ExecutionMemoryConfig,
        task_context: Option<&'a hawdb_core::RuntimeTaskContext>,
    ) -> Self {
        Self {
            join_planning: RelationalJoinPlanningContext::new(
                join_enumeration,
                RelationalJoinPlanningDirective::Auto,
            ),
            limits,
            execution_memory,
            task_context,
            memory_ledger: None,
            index_read_context: None,
        }
    }

    pub const fn limits(&self) -> RelationalQueryLimits {
        self.limits
    }

    pub const fn with_join_planning(
        mut self,
        join_planning: RelationalJoinPlanningDirective,
    ) -> Self {
        self.join_planning.directive = join_planning;
        self
    }

    pub const fn with_index_read_context<'b>(
        self,
        index_read_context: &'b hawdb_storage::relational_index_view::RelationalIndexReadContext,
    ) -> RelationalQueryResourceContext<'b>
    where
        'a: 'b,
    {
        RelationalQueryResourceContext {
            join_planning: self.join_planning,
            limits: self.limits,
            execution_memory: self.execution_memory,
            task_context: self.task_context,
            memory_ledger: self.memory_ledger,
            index_read_context: Some(index_read_context),
        }
    }

    pub(super) fn with_memory_ledger<'b>(
        self,
        memory_ledger: &'b QueryMemoryLedger,
    ) -> RelationalQueryResourceContext<'b>
    where
        'a: 'b,
    {
        RelationalQueryResourceContext {
            join_planning: self.join_planning,
            limits: self.limits,
            execution_memory: self.execution_memory,
            task_context: self.task_context,
            memory_ledger: Some(memory_ledger),
            index_read_context: self.index_read_context,
        }
    }

    pub(super) fn memory_ledger(&self) -> Result<QueryMemoryLedger> {
        match self.memory_ledger {
            Some(ledger) => Ok(ledger.clone()),
            None => QueryMemoryLedger::for_query(self.execution_memory, self.task_context),
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct RelationalJoinPlanningContext {
    enumeration: RelationalJoinEnumerationConfig,
    directive: RelationalJoinPlanningDirective,
}

impl RelationalJoinPlanningContext {
    const fn new(
        enumeration: RelationalJoinEnumerationConfig,
        directive: RelationalJoinPlanningDirective,
    ) -> Self {
        Self {
            enumeration,
            directive,
        }
    }
}

struct AdmittedRelationalExecution<'state, 'runtime, R: RelationalQueryStoreReader> {
    state: &'state RelationalState,
    index_read_mode: RelationalIndexReadMode<'state, R>,
    row_read_mode: RelationalRowReadMode<'state, R>,
    limits: RelationalQueryLimits,
    execution_memory: &'runtime hawdb_executor::ExecutionMemoryConfig,
    memory_ledger: QueryMemoryLedger,
    task_context: Option<&'runtime hawdb_core::RuntimeTaskContext>,
    index_read_context:
        Option<&'runtime hawdb_storage::relational_index_view::RelationalIndexReadContext>,
    planning_snapshot: Option<RelationalQueryPlanningSnapshot<'runtime>>,
}

pub struct RelationalQueryReadModes<
    'a,
    R: RelationalQueryStoreReader = crate::RelationalMaterializedReader,
> {
    index: RelationalIndexReadMode<'a, R>,
    row: RelationalRowReadMode<'a, R>,
    cost_contexts: Option<&'a RelationalJoinCostContexts>,
    index_runtime: Option<&'a RelationalIndexRuntime<'a, R>>,
}

impl<R: RelationalQueryStoreReader> Copy for RelationalQueryReadModes<'_, R> {}

impl<R: RelationalQueryStoreReader> Clone for RelationalQueryReadModes<'_, R> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'a, R: RelationalQueryStoreReader> RelationalQueryReadModes<'a, R> {
    pub const fn new(
        index: RelationalIndexReadMode<'a, R>,
        row: RelationalRowReadMode<'a, R>,
    ) -> Self {
        Self {
            index,
            row,
            cost_contexts: None,
            index_runtime: None,
        }
    }

    fn with_cost_contexts(mut self, cost_contexts: &'a RelationalJoinCostContexts) -> Self {
        self.cost_contexts = Some(cost_contexts);
        self
    }

    fn with_index_runtime(mut self, runtime: &'a RelationalIndexRuntime<'a, R>) -> Self {
        self.index_runtime = Some(runtime);
        self
    }

    fn with_memory_overlay<'b>(
        &'b self,
        tables: &'b BTreeSet<String>,
    ) -> RelationalQueryReadModes<'b, R>
    where
        'a: 'b,
    {
        RelationalQueryReadModes {
            index: self.index,
            row: RelationalRowReadMode::MemoryOverlay {
                base: &self.row,
                tables,
            },
            cost_contexts: self.cost_contexts,
            index_runtime: self.index_runtime,
        }
    }

    fn cost_context(self, binding: BindingId) -> RelationalAccessCostContext {
        self.cost_contexts
            .map_or_else(RelationalAccessCostContext::default, |contexts| {
                contexts.for_relation(binding)
            })
    }
}

#[cfg(any())]
impl RelationalIndexStoreReader for crate::RelationalMaterializedReader {
    fn relational_index_probe_statistics(
        &self,
        _table: &str,
        _index: &str,
        _prefix_len: usize,
    ) -> Option<hawdb_storage::relational_index_view::RelationalIndexProbeStatistics> {
        None
    }

    fn visit_relational_index_read_view_prefix_entries(
        &self,
        _table: &str,
        _index: &str,
        _prefix: &RelationalKey,
        _limits: hawdb_storage::relational::RelationalIndexReadLimits,
        _visit: impl FnMut(&RelationalKey, &RelationalKey) -> bool,
    ) -> Option<
        std::result::Result<
            hawdb_storage::relational_index_view::RelationalIndexReadViewReport,
            hawdb_storage::relational::RelationalIndexShadowError,
        >,
    > {
        None
    }

    fn visit_relational_index_read_view_prefix_entries_many(
        &self,
        _table: &str,
        _index: &str,
        _prefixes: &[RelationalKey],
        _limits: hawdb_storage::relational::RelationalIndexReadLimits,
        _visit: impl FnMut(&RelationalKey, &RelationalKey) -> bool,
    ) -> Option<
        std::result::Result<
            hawdb_storage::relational_index_view::RelationalIndexReadViewReport,
            hawdb_storage::relational::RelationalIndexShadowError,
        >,
    > {
        None
    }

    fn visit_relational_index_read_view_range_entries(
        &self,
        _table: &str,
        _index: &str,
        _scan: &hawdb_storage::relational::RelationalIndexRangeScan,
        _limits: hawdb_storage::relational::RelationalIndexReadLimits,
        _visit: impl FnMut(&RelationalKey, &RelationalKey) -> bool,
    ) -> Option<
        std::result::Result<
            hawdb_storage::relational_index_view::RelationalIndexReadViewReport,
            hawdb_storage::relational::RelationalIndexShadowError,
        >,
    > {
        None
    }
}

#[cfg(any())]
impl RelationalRowStoreReader for crate::RelationalMaterializedReader {
    type TransactionRows = ();

    fn open_relational_row_snapshot_reader(
        &self,
    ) -> Result<Option<hawdb_storage::relational::RelationalRowPageSnapshotReader>> {
        Ok(None)
    }

    fn open_relational_transaction_row_snapshot_reader(
        &self,
        _rows: &Self::TransactionRows,
    ) -> Result<hawdb_storage::relational::RelationalRowPageSnapshotReader> {
        Err(HawDBError::Execution(
            "materialized relational reader does not expose transaction rows".to_string(),
        ))
    }
}

/// Evaluates a FROM-less `SELECT` (e.g. `SELECT version();`) directly against
/// a synthetic zero-binding row, bypassing catalog resolution, access-path
/// selection, and join planning. WHERE subqueries qualify the implicit
/// input before projection or aggregation. A global aggregate still has one
/// group when that input is filtered out.
fn execute_fromless_select(
    select: &SelectStatement,
    parameters: &[Value],
    state: &RelationalState,
    stage_timings: RelationalSqlStageTimings,
    hydration: RelationalHydrationBudget,
    resources: &RelationalQueryResourceContext<'_>,
    subquery_filter: Option<&RelationalSubqueryFilter<'_>>,
) -> Result<RelationalQueryOutput> {
    let ledger = QueryMemoryLedger::new(hawdb_executor::memory::enforced_query_memory_budget(
        resources.execution_memory,
        resources.task_context,
    )?);
    expression::validate_projection_columns(select, state)?;
    validate_scalar_expressions(select, parameters, state)?;
    let schema = select_output_schema(select, state)?;
    for item in &select.order_by {
        compound::validate_output_order_item(item, &schema)?;
    }
    let limit = bind_bound(select.limit, parameters, "LIMIT")?;
    let offset = bind_bound(select.offset, parameters, "OFFSET")?;
    let bound = BoundRow::default();
    let mut rows = Vec::new();
    let mut reports = Vec::new();
    if limit != Some(0) && offset.unwrap_or_default() == 0 {
        let qualifies = subquery_filter.map_or(Ok(true), |filter| filter.matches(&bound))?;
        let mut payload_bytes = 0;
        if select.projection.iter().any(projection_contains_aggregate) {
            let (row, report) = aggregate::finish_fromless_group(
                select, parameters, state, &bound, qualifies, &ledger, resources,
            )?;
            reports.push(report);
            push_relational_output(row, &mut rows, &mut payload_bytes, resources.limits)?;
        } else if qualifies {
            let account = projection_memory::copy_account(&ledger);
            let _copies = projection_memory::admit_ordinary(
                select,
                &bound,
                parameters,
                &account,
                usize::MAX,
                false,
            )?;
            let row = expression::project_bound_row(&bound, &select.projection, parameters)?;
            push_relational_output(row, &mut rows, &mut payload_bytes, resources.limits)?;
        }
    }
    let rows = QueryRows::try_from_named_rows(schema, rows)?;
    let access_path = RelationalAccessPathDescriptor {
        kind: RelationalAccessPathKind::FullScan,
        name: "(no table)".to_string(),
        index_columns: Vec::new(),
        access_columns: BTreeSet::new(),
        equality_prefix_len: 0,
        order_prefix_len: 0,
        exclusive_range: false,
        range: None,
        reverse_order: false,
        unique_point: false,
        covering: false,
        requires_row_fetch: false,
        estimated_rows: 1,
    };
    Ok(RelationalQueryOutput {
        rows,
        stage_timings,
        join_planning: RelationalJoinPlanningOutcome::not_eligible(
            RelationalJoinPlanningReason::NoJoin,
            Vec::new(),
            RelationalJoinEnumerationConfig::default(),
        ),
        operator_cardinality_profiles: Vec::new(),
        intermediate_rows: 0,
        hydration,
        access_path,
        join_access_paths: Vec::new(),
        index_execution_evidence: Vec::new(),
        row_execution_evidence: RelationalRowExecutionEvidence {
            runtime_path: "no_from_clause",
            ..RelationalRowExecutionEvidence::default()
        },
        search_index_scan: None,
        blocking_operator_memory_reports: reports,
    })
}

#[derive(Debug, Clone)]
pub struct RelationalEphemeralQueryTable {
    pub schema: RelationalTableSchema,
    pub rows: Vec<RelationalRow>,
}

pub fn execute_prepared_relational_query_with_ephemeral_tables<R: RelationalQueryStoreReader>(
    prepared_sql: PreparedRelationalSql,
    parameters: &[Value],
    state: &RelationalState,
    read_modes: RelationalQueryReadModes<'_, R>,
    resources: RelationalQueryResourceContext<'_>,
    tables: Vec<RelationalEphemeralQueryTable>,
) -> Result<RelationalQueryOutput> {
    let mut scoped_state = state.clone();
    let mut names = BTreeSet::new();
    for table in tables {
        if !names.insert(table.schema.name.clone()) {
            return Err(HawDBError::Semantic(format!(
                "common table expression {} is specified more than once",
                table.schema.name
            )));
        }
        scoped_state
            .attach_ephemeral_query_table(table.schema, table.rows)
            .map_err(HawDBError::from_execution_error)?;
    }
    let read_modes = read_modes.with_memory_overlay(&names);
    execute_prepared_relational_query_with_resources(
        prepared_sql,
        parameters,
        &scoped_state,
        read_modes,
        resources,
    )
}

pub fn execute_prepared_relational_query_with_resources<'a, R: RelationalQueryStoreReader>(
    prepared_sql: PreparedRelationalSql,
    parameters: &[Value],
    state: &'a RelationalState,
    read_modes: RelationalQueryReadModes<'a, R>,
    resources: RelationalQueryResourceContext<'_>,
) -> Result<RelationalQueryOutput> {
    let bind_started = Instant::now();
    let parse_nanos = prepared_sql.parse_nanos;
    if prepared_sql.template.parameters.len() != parameters.len() {
        return Err(HawDBError::Semantic(format!(
            "PostgreSQL statement requires {} parameters, but {} parameters were supplied",
            prepared_sql.template.parameters.len(),
            parameters.len()
        )));
    }
    let initial_stage_timings = RelationalSqlStageTimings {
        parse_nanos,
        bind_nanos: elapsed_nanos(bind_started),
        ..RelationalSqlStageTimings::default()
    };
    if let (SqlStatement::Select(raw_select), Some(slot)) = (
        &prepared_sql.template.statement,
        prepared_sql.bound_plan.as_deref(),
    ) && preparation::is_cacheable_bound_select(raw_select, parameters)
    {
        let (prepared, snapshot) = preparation::prepare_cached_bound_select_with_snapshot(
            raw_select,
            slot,
            parameters,
            state,
            read_modes,
            resources,
            initial_stage_timings,
        )?;
        let mut execution = prepared.execution.admit(state, read_modes, resources)?;
        execution.planning_snapshot = Some(snapshot);
        return execution::execute_borrowed_select_timed(prepared, parameters, execution);
    }
    let prepared = Arc::unwrap_or_clone(prepared_sql.template);
    match prepared.statement {
        SqlStatement::Select(select) => execute_select_statement(
            select,
            parameters,
            state,
            read_modes,
            resources,
            initial_stage_timings,
        ),
        SqlStatement::Query(query) => compound::execute_query(
            query,
            parameters,
            state,
            read_modes,
            resources,
            initial_stage_timings,
        ),
        SqlStatement::Explain(explain) => {
            let mut select = match *explain.statement {
                SqlStatement::Query(query) => {
                    return compound::explain_query(
                        query,
                        parameters,
                        state,
                        read_modes,
                        resources,
                        initial_stage_timings,
                        explain.analyze,
                    );
                }
                SqlStatement::Select(select) => select,
                _ => {
                    return Err(HawDBError::Semantic(
                        "EXPLAIN only supports relational SELECT".to_string(),
                    ));
                }
            };
            if select.text_search().is_some() {
                crate::literal_coercion::coerce_select(&mut select, state, parameters)?;
                return text_search::explain_text_search_select(
                    &select,
                    parameters,
                    state,
                    read_modes,
                    if explain.analyze {
                        resources
                    } else {
                        RelationalQueryResourceContext {
                            task_context: None,
                            ..resources
                        }
                    },
                    initial_stage_timings,
                    explain.analyze,
                );
            }
            if window::select_contains_window(&select) {
                crate::literal_coercion::coerce_select(&mut select, state, parameters)?;
                return window::explain_window_select(
                    &select,
                    parameters,
                    state,
                    read_modes,
                    if explain.analyze {
                        resources
                    } else {
                        RelationalQueryResourceContext {
                            task_context: None,
                            ..resources
                        }
                    },
                    initial_stage_timings,
                    explain.analyze,
                );
            }
            if select.from.is_none() {
                return Err(HawDBError::Semantic(
                    "EXPLAIN does not support a FROM-less SELECT".to_string(),
                ));
            }
            // Ordinary EXPLAIN inspects bounded metadata without running the
            // execution task. ANALYZE retains its cancellation and deadline.
            let planning_resources = RelationalQueryResourceContext {
                task_context: if explain.analyze {
                    resources.task_context
                } else {
                    None
                },
                ..resources
            };
            let (prepared, snapshot) = prepare_relational_select_with_snapshot(
                select,
                parameters,
                state,
                read_modes,
                planning_resources,
                initial_stage_timings,
            )?;
            if !explain.analyze {
                return explain_select(
                    &prepared,
                    parameters,
                    resources.limits,
                    &snapshot.cost_contexts,
                    snapshot.index_context.evidence(),
                );
            }
            let mut execution = prepared.execution.admit(state, read_modes, resources)?;
            execution.planning_snapshot = Some(snapshot);
            let output = execute_select_timed(&prepared, parameters, execution, None)?;
            format_relational_explain(
                &prepared.statement,
                parameters,
                output,
                true,
                resources.limits,
            )
        }
        _ => Err(HawDBError::Semantic(
            "relational query entrypoint requires SELECT or EXPLAIN SELECT".to_string(),
        )),
    }
}

fn execute_select_statement<'a, R: RelationalQueryStoreReader>(
    select: SelectStatement,
    parameters: &[Value],
    state: &'a RelationalState,
    read_modes: RelationalQueryReadModes<'a, R>,
    resources: RelationalQueryResourceContext<'_>,
    stage_timings: RelationalSqlStageTimings,
) -> Result<RelationalQueryOutput> {
    execute_select_statement_with_filter(
        select,
        parameters,
        state,
        read_modes,
        resources,
        stage_timings,
        None,
    )
}

fn execute_select_statement_with_filter<'a, R: RelationalQueryStoreReader>(
    mut select: SelectStatement,
    parameters: &[Value],
    state: &'a RelationalState,
    read_modes: RelationalQueryReadModes<'a, R>,
    resources: RelationalQueryResourceContext<'_>,
    stage_timings: RelationalSqlStageTimings,
    subquery_filter: Option<&RelationalSubqueryFilter<'_>>,
) -> Result<RelationalQueryOutput> {
    if select.text_search().is_some() {
        crate::literal_coercion::coerce_select(&mut select, state, parameters)?;
        return text_search::execute_text_search_select(
            &select,
            parameters,
            state,
            read_modes,
            resources,
            stage_timings,
        );
    }
    if window::select_contains_window(&select) {
        crate::literal_coercion::coerce_select(&mut select, state, parameters)?;
        return window::execute_window_select(
            &select,
            parameters,
            state,
            read_modes,
            resources,
            stage_timings,
            subquery_filter,
        );
    }
    if select.from.is_none() {
        crate::literal_coercion::coerce_select(&mut select, state, parameters)?;
        return execute_fromless_select(
            &select,
            parameters,
            state,
            stage_timings,
            resources.limits.hydration,
            &resources,
            subquery_filter,
        );
    }
    let (prepared, snapshot) = prepare_relational_select_with_snapshot(
        select,
        parameters,
        state,
        read_modes,
        resources,
        stage_timings,
    )?;
    let mut execution = prepared.execution.admit(state, read_modes, resources)?;
    execution.planning_snapshot = Some(snapshot);
    execution::execute_select_owned_timed(prepared, parameters, execution, subquery_filter)
}

#[doc(hidden)]
pub fn execute_relational_query_sql_with_runtime<'a, R: RelationalQueryStoreReader>(
    sql: &str,
    parameters: &[Value],
    state: &'a RelationalState,
    read_modes: RelationalQueryReadModes<'a, R>,
    limits: RelationalQueryLimits,
    execution_memory: &hawdb_executor::ExecutionMemoryConfig,
    task_context: Option<&hawdb_core::RuntimeTaskContext>,
) -> Result<RelationalQueryOutput> {
    let started = Instant::now();
    let template = Arc::new(hawdb_sql::prepare_postgres_sql(sql)?);
    let prepared_sql = PreparedRelationalSql {
        template,
        parse_nanos: elapsed_nanos(started),
        bound_plan: None,
        bound_mutation: None,
    };
    execute_prepared_relational_query_with_resources(
        prepared_sql,
        parameters,
        state,
        read_modes,
        RelationalQueryResourceContext::new(
            RelationalJoinEnumerationConfig::default(),
            limits,
            execution_memory,
            task_context,
        ),
    )
}

#[derive(Clone, Copy)]
pub(super) struct BindingMeta<'a> {
    pub(super) binding: BindingId,
    pub(super) qualifier: &'a str,
    pub(super) schema: &'a RelationalTableSchema,
}

impl<'a> BindingMeta<'a> {
    #[inline]
    pub(super) fn table(&self) -> &'a str {
        self.schema.name.as_str()
    }
}

#[derive(Clone)]
pub(super) struct Binding<'a> {
    meta: &'a BindingMeta<'a>,
    row: Option<RelationalRowSource<'a>>,
}

impl<'a> Binding<'a> {
    #[inline]
    pub(super) fn new(meta: &'a BindingMeta<'a>, row: Option<RelationalRowSource<'a>>) -> Self {
        Self { meta, row }
    }

    #[inline]
    pub(super) fn binding(&self) -> BindingId {
        self.meta.binding
    }

    #[inline]
    pub(super) fn qualifier(&self) -> &'a str {
        self.meta.qualifier
    }

    #[inline]
    pub(super) fn schema(&self) -> &'a RelationalTableSchema {
        self.meta.schema
    }

    #[inline]
    pub(super) fn table(&self) -> &'a str {
        self.meta.table()
    }

    fn primary_key(&self) -> Option<&RelationalKey> {
        self.row.as_ref().map(RelationalRowSource::primary_key)
    }

    fn value(&self, ordinal: usize) -> Result<&RelationalValue> {
        match &self.row {
            Some(row) => row.value(ordinal),
            None => Ok(&RelationalValue::Null),
        }
    }
}

const INLINE_BOUND_ROW_BINDINGS: usize = 2;

#[derive(Clone, Default)]
pub(super) struct BoundRowBindings<'a> {
    inline: [Option<Binding<'a>>; INLINE_BOUND_ROW_BINDINGS],
    extra: Vec<Binding<'a>>,
}

// Keep `BindingMeta` compact (`<= 32 B`) and share it by reference inside `Binding`
// (`<= 48 B`), shrinking `inline-2` `BoundRowBindings` to `<= 120 B` (#2163).
#[cfg(target_pointer_width = "64")]
const _: () = {
    assert!(std::mem::size_of::<BindingMeta<'_>>() <= 32);
    assert!(std::mem::size_of::<Binding<'_>>() <= 48);
    assert!(std::mem::size_of::<BoundRowBindings<'_>>() <= 120);
};

impl<'a> BoundRowBindings<'a> {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn single(binding: Binding<'a>) -> Self {
        Self {
            inline: [Some(binding), None],
            extra: Vec::new(),
        }
    }

    pub(super) fn with_capacity(capacity: usize) -> Self {
        Self {
            inline: [None, None],
            extra: Vec::with_capacity(capacity.saturating_sub(INLINE_BOUND_ROW_BINDINGS)),
        }
    }

    pub(super) fn len(&self) -> usize {
        usize::from(self.inline[0].is_some())
            + usize::from(self.inline[1].is_some())
            + self.extra.len()
    }

    pub(super) fn extra_capacity(&self) -> usize {
        self.extra.capacity()
    }

    #[inline]
    pub(super) fn push(&mut self, binding: Binding<'a>) {
        if self.inline[0].is_none() {
            self.inline[0] = Some(binding);
        } else if self.inline[1].is_none() {
            self.inline[1] = Some(binding);
        } else {
            self.extra.push(binding);
        }
    }

    #[inline]
    pub(super) fn combine(left: &Self, right: &Self) -> Self {
        if left.extra.is_empty()
            && right.extra.is_empty()
            && let ([Some(l0), None], [Some(r0), None]) = (&left.inline, &right.inline)
        {
            return Self {
                inline: [Some(l0.clone()), Some(r0.clone())],
                extra: Vec::new(),
            };
        }
        let mut combined = Self::with_capacity(left.len().saturating_add(right.len()));
        combined.extend(left.iter().cloned());
        combined.extend(right.iter().cloned());
        combined
    }

    #[inline]
    pub(super) fn append_cloned(&mut self, other: &Self) {
        let inline_free =
            usize::from(self.inline[0].is_none()) + usize::from(self.inline[1].is_none());
        let overflow = other.len().saturating_sub(inline_free);
        if overflow > 0 {
            self.extra.reserve_exact(overflow);
        }
        for binding in other.iter() {
            self.push(binding.clone());
        }
    }

    pub(super) fn iter(&self) -> BoundRowBindingsIter<'a, '_> {
        BoundRowBindingsIter {
            bindings: self,
            index: 0,
            remaining: self.len(),
        }
    }

    #[cfg(test)]
    pub(super) fn reverse(&mut self) {
        let mut all: Vec<_> = std::mem::take(self).into_iter().collect();
        all.reverse();
        for binding in all {
            self.push(binding);
        }
    }

    #[cfg(test)]
    pub(super) fn pop(&mut self) -> Option<Binding<'a>> {
        if let Some(binding) = self.extra.pop() {
            return Some(binding);
        }
        if let Some(binding) = self.inline[1].take() {
            return Some(binding);
        }
        self.inline[0].take()
    }
}

impl<'a> Extend<Binding<'a>> for BoundRowBindings<'a> {
    fn extend<T: IntoIterator<Item = Binding<'a>>>(&mut self, iter: T) {
        for binding in iter {
            self.push(binding);
        }
    }
}

impl<'a> std::ops::Index<usize> for BoundRowBindings<'a> {
    type Output = Binding<'a>;

    fn index(&self, index: usize) -> &Self::Output {
        match index {
            0 => self.inline[0]
                .as_ref()
                .expect("binding index 0 out of bounds"),
            1 => self.inline[1]
                .as_ref()
                .expect("binding index 1 out of bounds"),
            _ => &self.extra[index - INLINE_BOUND_ROW_BINDINGS],
        }
    }
}

#[cfg(test)]
impl<'a> std::ops::IndexMut<usize> for BoundRowBindings<'a> {
    fn index_mut(&mut self, index: usize) -> &mut Self::Output {
        match index {
            0 => self.inline[0]
                .as_mut()
                .expect("binding index 0 out of bounds"),
            1 => self.inline[1]
                .as_mut()
                .expect("binding index 1 out of bounds"),
            _ => &mut self.extra[index - INLINE_BOUND_ROW_BINDINGS],
        }
    }
}

pub(super) struct BoundRowBindingsIter<'a, 'b> {
    bindings: &'b BoundRowBindings<'a>,
    index: usize,
    remaining: usize,
}

impl<'a, 'b> Iterator for BoundRowBindingsIter<'a, 'b> {
    type Item = &'b Binding<'a>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let item = match self.index {
            0 => self.bindings.inline[0].as_ref(),
            1 => self.bindings.inline[1].as_ref(),
            _ => self
                .bindings
                .extra
                .get(self.index - INLINE_BOUND_ROW_BINDINGS),
        }?;
        self.index += 1;
        self.remaining -= 1;
        Some(item)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl ExactSizeIterator for BoundRowBindingsIter<'_, '_> {}

pub(super) struct BoundRowBindingsIntoIter<'a> {
    inline: [Option<Binding<'a>>; INLINE_BOUND_ROW_BINDINGS],
    inline_index: usize,
    extra: std::vec::IntoIter<Binding<'a>>,
    remaining: usize,
}

impl<'a> Iterator for BoundRowBindingsIntoIter<'a> {
    type Item = Binding<'a>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        while self.inline_index < INLINE_BOUND_ROW_BINDINGS {
            let index = self.inline_index;
            self.inline_index += 1;
            if let Some(binding) = self.inline[index].take() {
                self.remaining -= 1;
                return Some(binding);
            }
        }
        let item = self.extra.next()?;
        self.remaining -= 1;
        Some(item)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl ExactSizeIterator for BoundRowBindingsIntoIter<'_> {}

impl<'a> IntoIterator for BoundRowBindings<'a> {
    type Item = Binding<'a>;
    type IntoIter = BoundRowBindingsIntoIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        let remaining = self.len();
        BoundRowBindingsIntoIter {
            inline: self.inline,
            inline_index: 0,
            extra: self.extra.into_iter(),
            remaining,
        }
    }
}

impl<'a, 'b> IntoIterator for &'b BoundRowBindings<'a> {
    type Item = &'b Binding<'a>;
    type IntoIter = BoundRowBindingsIter<'a, 'b>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

#[derive(Clone, Default)]
pub(super) struct BoundRow<'a> {
    bindings: BoundRowBindings<'a>,
}

impl<'a> BoundRow<'a> {
    #[inline]
    pub(super) fn single(binding: Binding<'a>) -> Self {
        Self {
            bindings: BoundRowBindings::single(binding),
        }
    }

    #[inline]
    pub(super) fn combine(left: &Self, right: &Self) -> Self {
        Self {
            bindings: BoundRowBindings::combine(&left.bindings, &right.bindings),
        }
    }
}

type SubqueryEvaluatorFn<'a> = dyn for<'row> FnMut(&BoundRow<'row>) -> Result<Option<bool>> + 'a;

pub(super) struct RelationalSubqueryFilter<'a> {
    evaluate: RefCell<&'a mut SubqueryEvaluatorFn<'a>>,
}

impl<'a> RelationalSubqueryFilter<'a> {
    pub(super) fn new(evaluate: &'a mut SubqueryEvaluatorFn<'a>) -> Self {
        Self {
            evaluate: RefCell::new(evaluate),
        }
    }

    fn matches(&self, row: &BoundRow<'_>) -> Result<bool> {
        Ok((self.evaluate.borrow_mut())(row)? == Some(true))
    }
}

impl BoundRow<'_> {
    fn schema_bindings(
        &self,
    ) -> impl ExactSizeIterator<Item = crate::physical_plan::RelationalPhysicalOutputBindingRef<'_>>
    {
        self.bindings.iter().map(|binding| {
            crate::physical_plan::RelationalPhysicalOutputBindingRef {
                binding: binding.binding(),
                table: binding.table(),
                qualifier: binding.qualifier(),
            }
        })
    }
}
